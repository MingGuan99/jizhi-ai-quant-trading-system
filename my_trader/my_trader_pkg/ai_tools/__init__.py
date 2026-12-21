"""AI 工具注册中心.

将交易系统核心功能（逆回购、新股申购、条件单、资金管理等）
原子化为 AI / LLM 可调用的标准化工具，支持自动生成
OpenAI / Anthropic / MCP function calling JSON Schema.

设计原则：
- 每个 tool 是现有 IPC handler 的无状态薄 wrapper
- Tool schema 一次注册，多处使用（LLM / Web UI / CLI / MCP）
- 内核逻辑不做任何改动，仅加描述层

Phase 1 S1.1 (2026-05-14): Schema v2 扩展
- ``latency_class`` / ``venue_aware`` / ``side_effect`` / ``rbac_scope`` /
  ``audit_level`` / ``rate_limit`` / ``rollback_tool`` 等约束字段
- ``ToolRegistry.invoke()`` 接受 ``source=`` 标签 + ``caller_role=`` 做 RBAC
- 注册时自动跑 ``ToolSchema.validate()`` (fail-fast)
- 调用钩子 (``register_invocation_hook``) 供审计 / 指标 / trace 接入
"""

from __future__ import annotations

from my_trader_pkg.ai_tools.registry import (
    InvocationHook,
    InvocationSource,
    ToolHandler,
    ToolRegistry,
    get_tool_registry,
    reset_tool_registry,
)
from my_trader_pkg.ai_tools.schema import (
    AuditLevel,
    LatencyClass,
    SideEffect,
    ToolSchema,
    p,
    parse_rate_limit,
    to_anthropic_tools,
    to_mcp_tools,
    to_openai_function,
    to_openai_functions,
)

__all__ = [
    "AuditLevel",
    "InvocationHook",
    "InvocationSource",
    "LatencyClass",
    "SideEffect",
    "ToolHandler",
    # Registry
    "ToolRegistry",
    # Schema
    "ToolSchema",
    "get_tool_registry",
    "p",
    "parse_rate_limit",
    "reset_tool_registry",
    "to_anthropic_tools",
    "to_mcp_tools",
    # 协议导出
    "to_openai_function",
    "to_openai_functions",
]
