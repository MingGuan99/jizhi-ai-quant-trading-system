"""HX Monitor IPC 层

基于 Unix Domain Socket 的 Engine ↔ Web 双向通信.
零外部依赖，仅使用 Python 标准库（asyncio, socket, json, struct）.
"""

from typing import Any

from .messages import (
    ACK_SUFFIX,
    CMD_CLOSE_POSITION,
    CMD_EMERGENCY_STOP,
    CMD_REVERSE_POSITION,
    CMD_STRATEGY_PAUSE,
    CMD_STRATEGY_RESUME,
    CMD_STRATEGY_START,
    CMD_STRATEGY_STOP,
    CMD_UPDATE_PARAMS,
    EVT_DASHBOARD_METRICS,
    EVT_ORDER_UPDATE,
    EVT_POSITION_UPDATE,
    EVT_QUOTE_UPDATE,
    EVT_SNAPSHOT_DATA,
    EVT_STRATEGY_STATUS,
    MAX_FRAME_SIZE,
    REQ_SNAPSHOT,
    ack_type_of,
    create_message,
    encode_frame,
    get_serialization_format,
    new_message_id,
    read_frame,
    set_serialization_format,
    write_frame,
)


# 惰性暴露 engine_server / web_client 类，避免循环导入：
# engine_config 在模块级调用 _default_runtime_dir() → from ipc.socket_utils import _runtime_dir
# 会先执行本包 __init__；若在此顶层 import engine_server，engine_server 又回 import socket_utils，
# 而 socket_utils 尚未完成初始化 → ImportError: cannot import name '_enable_tcp_nodelay'。
# 代码库内一律用 `from ipc import engine_server as es` / `import ipc.engine_server` 子模块导入，
# 无顶层 `from ipc import EngineIPCServer` 直用，故用 __getattr__ 惰性暴露以保 API 兼容。
def __getattr__(name: str) -> Any:
    if name == "EngineIPCServer":
        from .engine_server import EngineIPCServer

        return EngineIPCServer
    if name in ("EventsClient", "CommandClient"):
        from .web_client import CommandClient, EventsClient

        return {"EventsClient": EventsClient, "CommandClient": CommandClient}[name]
    raise AttributeError(f"module 'ipc' has no attribute {name!r}")


__all__ = [
    "ACK_SUFFIX",
    "CMD_CLOSE_POSITION",
    "CMD_EMERGENCY_STOP",
    "CMD_REVERSE_POSITION",
    "CMD_STRATEGY_PAUSE",
    "CMD_STRATEGY_RESUME",
    "CMD_STRATEGY_START",
    "CMD_STRATEGY_STOP",
    "CMD_UPDATE_PARAMS",
    "EVT_DASHBOARD_METRICS",
    "EVT_ORDER_UPDATE",
    "EVT_POSITION_UPDATE",
    "EVT_QUOTE_UPDATE",
    "EVT_SNAPSHOT_DATA",
    "EVT_STRATEGY_STATUS",
    "MAX_FRAME_SIZE",
    "REQ_SNAPSHOT",
    "CommandClient",
    "EngineIPCServer",
    "EventsClient",
    "ack_type_of",
    "create_message",
    "encode_frame",
    "get_serialization_format",
    "new_message_id",
    "read_frame",
    "set_serialization_format",
    "write_frame",
]
