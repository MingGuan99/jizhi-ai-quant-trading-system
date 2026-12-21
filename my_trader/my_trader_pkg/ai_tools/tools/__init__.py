"""AI 工具集 —— 将交易系统核心功能原子化为 LLM 可调用的标准化工具.

每个子模块对应一个功能域，通过 ``register_all(dispatcher)`` 模式
注册到全局 ToolRegistry。
"""

from __future__ import annotations
