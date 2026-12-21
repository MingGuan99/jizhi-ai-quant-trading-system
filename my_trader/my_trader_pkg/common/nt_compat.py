"""NautilusTrader 1.231.0 兼容接缝。

NT 1.231.0 暴露 ``ExecutionEngine.registered_clients``（ClientId 列表）和
``get_clients_for_orders``，但没有按 ClientId 返回已注册 client 对象的公共
读取接口。纸面装配、通道交叉校验和快照都需要对象本身，因此只能集中保留
一个版本探针；禁止在业务模块继续散落直读 ``ExecutionEngine._clients``。

NT 2.0.0rc8 起 ``LiveNode``（pyo3）无 ``kernel`` 属性、无 engine 公开访问面，
engine 形态的 ``execution_client_registry`` 无从取 engine 对象；对象级清单改经
应用层注册表（#10109 ``runtime_data_clients`` / ``runtime_exec_clients`` 接缝，
由 :mod:`my_trader_pkg.engine.live_node_compat` 在工厂 create 期填充），
读取接缝是 :func:`node_client_registry`。
"""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from typing import Any

NT_EXECUTION_CLIENT_REGISTRY_ATTR = "_clients"
NT_COMPAT_VERSION = "1.231.0"


class NTExecutionClientRegistryUnavailable(RuntimeError):
    """NT execution client 注册表尚不可用，可由装配层安全降级。"""


def execution_client_registry(exec_engine: Any) -> dict[Any, Any]:
    """读取 NT 1.231.0 execution client 注册表的只读快照。

    该函数是唯一允许触达 ``_clients`` 的业务接缝。属性缺失、非映射或
    版本声明不符均显式抛错，防止升级后静默漏接纸面账户或通道校验。
    """

    assert_public_client_enumeration_gap(exec_engine)
    try:
        clients = getattr(exec_engine, NT_EXECUTION_CLIENT_REGISTRY_ATTR)
    except AttributeError as exc:
        raise NTExecutionClientRegistryUnavailable(
            "NautilusTrader 1.231.0 execution client 注册表接缝已变化："
            f"缺少 {NT_EXECUTION_CLIENT_REGISTRY_ATTR!r}；"
            "请先核对 NT 的公开替代接口再升级"
        ) from exc
    if not isinstance(clients, Mapping):
        raise RuntimeError(
            "NautilusTrader execution client 注册表类型不兼容："
            f"期望 Mapping，实际 {type(clients).__name__}"
        )
    return dict(clients)


def assert_public_client_enumeration_gap(exec_engine: Any) -> None:
    """版本探针：确认当前 NT 仍无对象级公共枚举替代。

    若未来出现 ``get_client``/``clients`` 公共接口，测试应促使调用方迁移，
    不允许继续扩大私有接缝使用面。

    探针必须用 ``inspect.getattr_static`` 而非 ``hasattr``：后者会触发
    ``__getattr__``，使 ``MagicMock`` 等测试替身对任意名字恒真，把版本探针变成
    误报源（2026-10-04 L3 全量红：装配单测被探针 RuntimeError 打穿）。
    ``getattr_static`` 只查静态定义（实例 ``__dict__`` 与类型），真对象确实新增
    公共接口时才判 True，探针语义不削弱。
    """

    public_names = ("get_client", "clients", "execution_clients")
    available = [
        name for name in public_names if inspect.getattr_static(exec_engine, name, None) is not None
    ]
    if available:
        raise RuntimeError(
            "NT 已提供对象级公共 client 接口 "
            f"{available!r}；请迁移 nt_compat.execution_client_registry"
        )


def node_client_registry(node: Any, *, kind: str = "exec") -> dict[Any, Any]:
    """读取节点客户端注册表的只读快照（rc8 应用层接缝，1.231 kernel 方言回退）。

    rc8 ``LiveNode`` 无 ``kernel`` 属性、无 engine 公开访问面（K1 实证公开面仅
    ``environment/trader_id/instance_id/is_running/cache/portfolio`` + add_*/run/
    stop/dispose），对象级清单的唯一合规来源是 #10109 应用层接缝：
    ``LiveNodeAssembly`` 在 build 期由工厂出口捕获真 client，按 ``str(name)``
    登记进 ``runtime_exec_clients`` / ``runtime_data_clients``（公开属性契约由
    #10196 合入的 ``tests/test_ctp_node_assembly.py`` 钉死，键为字符串）。

    读取顺序（compat 层双方言）：

    1. ``node.runtime_exec_clients`` / ``node.runtime_data_clients``（rc8），
       键统一归一化为 ``ClientId``（与旧 ``engine._clients`` 消费方口径一致，
       空键跳过）；
    2. 仍说 kernel 方言的节点（1.231 节点 / 审计替身）回退
       ``execution_client_registry(node.kernel.{exec,data}_engine)`` ——
       该路径自带版本探针与 fail-closed 校验，键本就是 ``ClientId``。

    两条路都不可用时显式抛错，防止升级后静默漏接纸面账户或通道校验
    （与 :func:`execution_client_registry` 同口径）。直接传 rc8 原生
    ``LiveNode`` 会因缺少 ``runtime_*_clients`` 显式报错，不做静默降级。
    """
    if kind not in ("exec", "data"):
        raise ValueError(f"kind 必须是 'exec' 或 'data'，实际 {kind!r}")
    attr = "runtime_exec_clients" if kind == "exec" else "runtime_data_clients"
    clients = getattr(node, attr, None)
    if isinstance(clients, Mapping):
        from nautilus_trader.model import ClientId

        normalized: dict[Any, Any] = {}
        for key, client in clients.items():
            if key is None:
                continue
            try:
                normalized[ClientId(str(key))] = client
            except Exception as exc:  # ClientId 构造拒收（如空串/非法字符）
                raise RuntimeError(
                    f"rc8 应用层客户端注册表键不合法：{key!r}（{type(key).__name__}）：{exc}"
                ) from exc
        return normalized
    kernel = getattr(node, "kernel", None)
    engine = getattr(kernel, "exec_engine" if kind == "exec" else "data_engine", None)
    if engine is not None:
        return execution_client_registry(engine)
    raise NTExecutionClientRegistryUnavailable(
        "节点未提供任何客户端注册表接缝：rc8 应用层 "
        f"{attr!r}（由 LiveNodeAssembly build 期工厂出口捕获填充）与旧 "
        "kernel.{exec,data}_engine 均不可用；请先核对节点装配路径"
        "（rc8 原生 LiveNode 无 kernel/engine 访问面）"
    )


__all__ = [
    "NT_COMPAT_VERSION",
    "NT_EXECUTION_CLIENT_REGISTRY_ATTR",
    "NTExecutionClientRegistryUnavailable",
    "assert_public_client_enumeration_gap",
    "execution_client_registry",
    "node_client_registry",
]
