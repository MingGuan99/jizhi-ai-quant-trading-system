"""重连基础设施 — ``ReconnectState`` 通用重连状态机 StrEnum.

.. rubric:: 多通道重连架构 (C-04 + D-03 终态, 2026-05-08)

本项目有 6 个独立的重连循环，分别对应不同通信通道.
共性已收敛至 ``common.retry.RetryPolicy``，各通道重连后独有的编排步骤
（新建 SDK 实例、重订阅、对账等）刻意保持独立以避免单点失效.

Round 6 收敛 (2026-05-10): 移除零调用的 ``ReconnectLoop`` 通用类，
仅保留被广泛使用的 ``ReconnectState`` 枚举.

Issue1 修复 (2026-05-10): 从普通类升级为 ``(str, Enum)`` StrEnum，
恢复类型安全 — 此前 ``_state: str`` 标注让 mypy 无法捕获无效赋值.
"""

from __future__ import annotations

from enum import Enum


class ReconnectState(str, Enum):
    """通用重连状态机 StrEnum (D-25 收敛, 2026-05-08).

    Why: 原放在 ``adapters/huaxin/market/errors.py`` 与重连功能模块耦合,
    实际是与具体异常无关的纯状态枚举, 适合放在 ``common/reconnect`` 与
    ``ReconnectLoop`` / ``RetryPolicy`` 同包. ``adapters.huaxin.market.errors``
    仍 re-export 此符号保留向后兼容.

    How to apply: 新代码直接 ``from common.reconnect import ReconnectState``.
    """

    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    CONNECTED = "CONNECTED"
    RECONNECTING = "RECONNECTING"
    FATAL_ERROR = "FATAL_ERROR"


__all__ = ["ReconnectState"]
