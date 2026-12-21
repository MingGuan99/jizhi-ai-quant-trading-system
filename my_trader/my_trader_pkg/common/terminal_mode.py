"""终端启动模式的唯一传递合同；CLI 决定，子进程只消费。"""

from __future__ import annotations

from my_trader_pkg.env_utils import env_str_raw

MODE_ENV = "MT_TERMINAL_MODE"
STACK = "stack"
WEB_ONLY = "web-only"


def current_mode() -> str:
    """显式 launcher 环境借用，不读取热配置或另建偏好注册表。"""
    mode = env_str_raw(MODE_ENV, STACK)
    if mode not in {STACK, WEB_ONLY}:
        raise ValueError(f"未知终端运行模式：{mode!r}")
    return mode
