"""Nautilus Sandbox 符号（rc7 单路径）.

NT 2.0.0rc7 把 Sandbox 执行客户端运行时 Rust 化，只保留包顶层公共 API：

- ``SandboxExecutionClientConfig``：配置（``fee_model`` 必填，含零费模型）；
- ``SandboxExecutionClientFactory``：原生工厂，无 Python ``create``/子类注入面。

1.231 的 ``adapters.sandbox.execution`` / ``adapters.sandbox.factory`` 私有模块、
``SandboxLiveExecClientFactory`` 旧符号名与 ``LEGACY_PYTHON_CLIENT`` 双栈开关均已删除
（用户裁决：过渡/兼容代码彻底删除）。本模块把 rc7 的**不可注入**姿态显式化：
``SandboxExecutionClient`` 是 fail-closed 标记类，构造即报错；恢复态 Python 工厂
不可派生时由 ``restorable_factory_unavailable_reason()`` 给出显式 fail-closed 文案。
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

_SANDBOX = import_module("nautilus_trader.adapters.sandbox")

SandboxExecutionClientConfig = _SANDBOX.SandboxExecutionClientConfig
SandboxExecutionClientFactory = _SANDBOX.SandboxExecutionClientFactory


class SandboxExecutionClient:
    """rc7 原生 Sandbox 客户端标记（不可构造、不可派生）.

    rc7 的客户端由 Rust 工厂在节点内部构建，不向 Python 暴露类型；构造本标记
    直接 fail-closed，避免调用方误以为还能像 1.231 那样注入 Python guard。
    """

    account_id: Any
    venue: Any
    exchange: Any
    _clock: Any

    def __init__(self, *_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError(
            "NT 2.x 的 SandboxExecutionClient 是原生 Rust 客户端，Python 侧不可注入"
            "（Tolerant/Restorable 容错子类仅 1.231 可用，已删除）"
        )

    def submit_order(self, command: Any) -> None:
        raise RuntimeError("rc7 原生 Sandbox 客户端不可在 Python 侧调用")

    def submit_order_list(self, command: Any) -> None:
        raise RuntimeError("rc7 原生 Sandbox 客户端不可在 Python 侧调用")

    def connect(self) -> None:
        raise RuntimeError("rc7 原生 Sandbox 客户端不可在 Python 侧调用")

    def on_data(self, data: Any) -> None:
        raise RuntimeError("rc7 原生 Sandbox 客户端不可在 Python 侧调用")


def supports_python_restorable_factory() -> bool:
    """恢复态「快照绑定工厂」在 rc7 不可派生（显式 fail-closed）。"""

    return False


def restorable_factory_unavailable_reason() -> str:
    """rc7 恢复工厂不可用的 fail-closed 说明。"""

    return (
        "当前 NautilusTrader 使用 rc7 原生 Rust SandboxExecutionClientFactory："
        "不可派生 Python 恢复工厂，启动对账无法上报账本持仓。"
        "该泳道已显式 fail-closed（不静默降级为空仓/原生工厂），"
        "跨日恢复需等待 rc7 公共恢复注入面落定。"
    )


def native_factory() -> Any:
    """返回 rc7 包顶层公共 Sandbox 工厂。"""

    return SandboxExecutionClientFactory


__all__ = [
    "SandboxExecutionClient",
    "SandboxExecutionClientConfig",
    "SandboxExecutionClientFactory",
    "native_factory",
    "restorable_factory_unavailable_reason",
    "supports_python_restorable_factory",
]
