"""AI Tool Schema —— 工具描述与 OpenAI / Anthropic function calling 格式生成.

每个工具在此定义其名称、参数 JSON Schema、返回值 Schema，
以及 LLM 可理解的描述文本。一次注册，多处使用。

从 python/ai_tools/ 新建（AI 原生平台架构：下沉同质化功能为 AI 工具）.

Schema v2 (Phase 1 S1.1, 2026-05-14)
====================================
本模块在 v1 基础上**纯增量**新增字段，全部带合理默认值，向后兼容。
新增字段对应 ``AI_NATIVE_PLATFORM_ARCHITECTURE.md §4.1`` 的红线约束：

- ``latency_class``  —— AI/HFT 边界 (R1):
  * ``read_snapshot`` = AI 进程内只读, 不跨 IPC, <10ms
  * ``ai_decision``   = 跨进程 IPC + LLM, 允许秒级
  * ``hft_path``      = 触发到 HFT 进程执行 (下单/撤单/改单)
- ``venue_aware``    —— 双通道路由 (R3):
  * ``False`` (默认) = 工具传 InstrumentId, 通道由 venue_router 决定
  * ``True``         = 运维工具显式接受 channel hint
- ``rate_limit``     —— AI 失控防护: ``"10/min"`` / ``"5/sec"`` / ``"100/hour"``
- ``side_effect``    —— read / write / destructive, 影响审批与审计级别
- ``rbac_scope``     —— 允许调用的角色 (``["trader"]`` / ``["admin"]`` / 空=所有)
- ``audit_level``    —— none / log / worm (worm 写入归档审计)
- ``rollback_tool``  —— 反向操作工具名 (供 LLM 主动纠错时使用)
- ``cost_estimate``  —— ``{"tokens": int, "latency_ms": int, "usd": float}``
- ``ttl_seconds``    —— 结果缓存 TTL (只读工具适用)

v1 调用方零改动：未提供新字段时使用安全默认值 (read / ai_decision / venue 无感).
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any, Literal

logger = logging.getLogger("hx.ai_tools.schema")


# ──────────────────────────────────────────────────────────────────
# Schema v2 字段枚举（保持 Literal 让类型检查发现拼写错误）
# ──────────────────────────────────────────────────────────────────

LatencyClass = Literal["read_snapshot", "ai_decision", "hft_path"]
"""工具所属延迟分级。决定其能否在 HFT 域以外被随意调用。

- ``read_snapshot``: AI 进程内只读快照, 不跨 IPC。<10ms。
- ``ai_decision``:   跨进程 IPC + 可能含 LLM。允许秒级。**默认**。
- ``hft_path``:      触发 HFT 进程内的实际执行 (下单/撤单/改单/改仓位)。
                     执行段走与人工命令完全相同的 PreTradeRiskPipeline。
"""

SideEffect = Literal["read", "write", "destructive"]
"""工具的写副作用强度。决定审批与审计级别。

- ``read``:        无副作用 (查询/解释/模拟)。
- ``write``:       新增/修改对象 (下单/改单/改限额)，可逆。
- ``destructive``: 破坏性操作 (撤销批量订单/通道切换/重置风控状态)，需双人审批。
"""

AuditLevel = Literal["none", "log", "worm"]
"""审计写入级别。

- ``none``: 不写审计 (调试工具)。
- ``log``:  写入 ``ai_decision.jsonl`` (滚动归档)。**默认**。
- ``worm``: 写入 WORM (Write-Once-Read-Many) 归档，监管/合规级别。
"""


# ──────────────────────────────────────────────────────────────────
# 速率限制解析
# ──────────────────────────────────────────────────────────────────

_RATE_LIMIT_RE = re.compile(
    r"^\s*(?P<count>\d+)\s*/\s*(?P<unit>sec|second|min|minute|hour|hr|day)\s*$",
    re.IGNORECASE,
)
_UNIT_TO_SECONDS = {
    "sec": 1.0,
    "second": 1.0,
    "min": 60.0,
    "minute": 60.0,
    "hour": 3600.0,
    "hr": 3600.0,
    "day": 86400.0,
}


def parse_rate_limit(spec: str | None) -> tuple[int, float] | None:
    """解析速率限制字符串 → ``(count, window_seconds)``.

    Parameters
    ----------
    spec : str | None
        形如 ``"10/min"`` / ``"5/sec"`` / ``"100/hour"``. ``None`` 或空串
        返回 ``None`` (无限速).

    Returns
    -------
    tuple[int, float] | None
        ``(允许次数, 滑动窗口秒数)``; 解析失败时返回 ``None``.

    Examples
    --------
    >>> parse_rate_limit("10/min")
    (10, 60.0)
    >>> parse_rate_limit("5/sec")
    (5, 1.0)
    >>> parse_rate_limit(None) is None
    True
    """
    if not spec or not spec.strip():
        return None
    m = _RATE_LIMIT_RE.match(spec)
    if m is None:
        logger.warning("parse_rate_limit: 无法解析 %r, 视为无限速", spec)
        return None
    count = int(m.group("count"))
    unit = m.group("unit").lower()
    window = _UNIT_TO_SECONDS.get(unit)
    if count <= 0 or window is None:
        return None
    return count, window


# ──────────────────────────────────────────────────────────────────
# ToolSchema 主类
# ──────────────────────────────────────────────────────────────────


@dataclass
class ToolSchema:
    """AI 工具描述 —— 一次注册，多处使用（LLM / Web UI / CLI / MCP）.

    Attributes
    ----------
    name : str
        工具名，与 IPC command type 对应，如 ``"reverse_repo_auto"``.
    description : str
        人类可读 + LLM 可理解的描述。这是 LLM 决定何时调用此工具的
        关键信息，应包含：功能说明、适用场景、限制条件、副作用.
    parameters : dict
        JSON Schema (Draft 2020-12) 描述工具参数.
    returns : dict
        JSON Schema 描述工具返回值结构.
    category : str
        工具分类：``"cash_mgmt"`` / ``"trading"`` / ``"conditional"`` /
        ``"risk"`` / ``"info"`` / ``"orchestration"`` / ``"ops"`` (双通道运维).
    require_confirmation : bool
        True 表示 AI 调用前需用户确认（涉及资金或持仓变更的操作）.
    tags : list[str]
        搜索/过滤标签.

    Schema v2 新增字段（Phase 1 S1.1）
    ----------------------------------
    latency_class : LatencyClass
        延迟分级；默认 ``"ai_decision"``. 见模块 docstring.
    venue_aware : bool
        是否需感知双通道 (华鑫 / xtquant). 默认 ``False`` (通道无感, 由
        ``venue_router`` 路由). 仅运维工具 (``check_channel_health`` /
        ``failover_channel``) 应设 ``True``.
    rate_limit : str | None
        速率限制, 如 ``"10/min"``. ``None`` = 无限速. 解析见
        :func:`parse_rate_limit`.
    side_effect : SideEffect
        写副作用强度. 默认 ``"read"``.
    rbac_scope : list[str]
        允许调用的角色列表; 空列表表示不限. 例:
        ``["admin"]`` (仅管理员) / ``["trader", "pm"]``.
    audit_level : AuditLevel
        审计写入级别. 默认 ``"log"``.
    rollback_tool : str | None
        反向操作工具名 (供 LLM / 审批面板主动纠错时使用). 例如
        ``submit_order`` 的 ``rollback_tool="cancel_order"``.
    cost_estimate : dict
        粗略成本估算: ``{"tokens": int, "latency_ms": int, "usd": float}``.
        给 Planner / 配额管理参考.
    ttl_seconds : int | None
        只读工具的结果缓存 TTL. ``None`` 表示不缓存.
        注 (A-019, 2026-08-16): 当前 ToolRegistry **无缓存实现**, 该字段仅作
        声明性元数据, 不产生实际缓存; 新工具不得再声明此字段以免误导调用方.
    """

    name: str
    description: str
    parameters: dict[str, Any]
    returns: dict[str, Any]
    category: str = "general"
    require_confirmation: bool = False
    tags: list[str] = field(default_factory=list)

    # ── Schema v2 (P1 S1.1) ────────────────────────────────────────
    latency_class: LatencyClass = "ai_decision"
    venue_aware: bool = False
    rate_limit: str | None = None
    side_effect: SideEffect = "read"
    rbac_scope: list[str] = field(default_factory=list)
    audit_level: AuditLevel = "log"
    rollback_tool: str | None = None
    cost_estimate: dict[str, Any] = field(default_factory=dict)
    ttl_seconds: int | None = None

    # ──────────────────────────────────────────────────────────────
    # 自检 (Phase 1 S1.1)
    # ──────────────────────────────────────────────────────────────

    def validate(self) -> list[str]:
        """对 v2 字段做一致性自检. 返回违规列表 (空 = 通过).

        校验规则
        --------
        - ``hft_path`` 工具必须 ``require_confirmation=True``
          (确保 AI 触发实盘下单必经审批)
        - ``destructive`` 工具必须 ``audit_level="worm"``
          (破坏性操作必须归档)
        - ``destructive`` 工具必须 ``require_confirmation=True``
        - ``side_effect`` 为 write/destructive 的**资金域**工具 (category ∈
          trading/conditional/cash_mgmt/after_hours/orchestration) 必须
          ``require_confirmation=True``
          (A-017: 审批只发生在 ApprovalGate 层, 资金域写工具漏标 confirmation
          会被裸放行; research/kg/cf/rlhf 等非资金记录类写工具豁免)
        - ``venue_aware=True`` 工具必须 ``rbac_scope`` 非空
          (双通道运维默认仅管理员可用)
        - ``rate_limit`` 字符串必须可解析
        - ``hft_path`` 工具不允许 ``latency_class="read_snapshot"`` 矛盾
        """
        violations: list[str] = []

        if self.latency_class == "hft_path" and not self.require_confirmation:
            violations.append(
                f"{self.name}: latency_class=hft_path 必须 require_confirmation=True (R1)"
            )

        _funds_categories = ("trading", "conditional", "cash_mgmt", "after_hours", "orchestration")
        if (
            self.side_effect in ("write", "destructive")
            and not self.require_confirmation
            and self.category in _funds_categories
        ):
            violations.append(
                f"{self.name}: 资金域写工具 (category={self.category}) 必须 "
                f"require_confirmation=True (A-017)"
            )

        if self.side_effect == "destructive":
            if self.audit_level != "worm":
                violations.append(f"{self.name}: side_effect=destructive 必须 audit_level=worm")
            if not self.require_confirmation:
                violations.append(
                    f"{self.name}: side_effect=destructive 必须 require_confirmation=True"
                )

        if self.venue_aware and not self.rbac_scope:
            violations.append(
                f"{self.name}: venue_aware=True 必须设 rbac_scope (R3 双通道运维默认仅管理员)"
            )

        if self.rate_limit is not None and parse_rate_limit(self.rate_limit) is None:
            violations.append(
                f"{self.name}: rate_limit={self.rate_limit!r} 无法解析 (应形如 '10/min')"
            )

        if self.latency_class == "hft_path" and self.side_effect == "read":
            violations.append(f"{self.name}: latency_class=hft_path 但 side_effect=read 自相矛盾")

        return violations

    # ──────────────────────────────────────────────────────────────
    # 协议导出
    # ──────────────────────────────────────────────────────────────

    def to_openai_function(self) -> dict[str, Any]:
        """生成 OpenAI function calling 兼容的工具描述.

        Returns
        -------
        dict
            ``{"type": "function", "function": {"name": ..., "description": ..., "parameters": ...}}``
        """
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.parameters,
            },
        }

    def to_anthropic_tool(self) -> dict[str, Any]:
        """生成 Anthropic Claude tool use 兼容的工具描述.

        Returns
        -------
        dict
            ``{"name": ..., "description": ..., "input_schema": ...}``
        """
        return {
            "name": self.name,
            "description": self.description,
            "input_schema": self.parameters,
        }

    def to_mcp_tool(self) -> dict[str, Any]:
        """生成 MCP (Model Context Protocol) 兼容的工具描述.

        MCP 协议字段与 Anthropic 几乎一致, 但增加 ``annotations`` 描述
        副作用与安全性, 便于 MCP 客户端展示。

        Returns
        -------
        dict
            含 ``name`` / ``description`` / ``inputSchema`` / ``annotations``.
        """
        return {
            "name": self.name,
            "description": self.description,
            "inputSchema": self.parameters,
            "annotations": {
                "readOnlyHint": self.side_effect == "read",
                "destructiveHint": self.side_effect == "destructive",
                "idempotentHint": self.side_effect == "read",
                # 自定义扩展字段 (MCP 允许)
                "x-latency-class": self.latency_class,
                "x-venue-aware": self.venue_aware,
                "x-require-confirmation": self.require_confirmation,
                "x-rbac-scope": list(self.rbac_scope),
            },
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "parameters": self.parameters,
            "returns": self.returns,
            "category": self.category,
            "require_confirmation": self.require_confirmation,
            "tags": list(self.tags),
            # v2
            "latency_class": self.latency_class,
            "venue_aware": self.venue_aware,
            "rate_limit": self.rate_limit,
            "side_effect": self.side_effect,
            "rbac_scope": list(self.rbac_scope),
            "audit_level": self.audit_level,
            "rollback_tool": self.rollback_tool,
            "cost_estimate": dict(self.cost_estimate),
            "ttl_seconds": self.ttl_seconds,
        }


# ──────────────────────────────────────────────────────────────────
# 批量导出辅助
# ──────────────────────────────────────────────────────────────────


def to_openai_function(schema: ToolSchema) -> dict[str, Any]:
    """单个 ToolSchema → OpenAI function calling dict."""
    return schema.to_openai_function()


def to_openai_functions(
    schemas: list[ToolSchema],
    category: str | None = None,
) -> list[dict[str, Any]]:
    """批量 ToolSchema → OpenAI function calling 列表.

    Parameters
    ----------
    schemas : list[ToolSchema]
        工具 schema 列表.
    category : str, optional
        按分类过滤，为 None 时不过滤.

    Returns
    -------
    list[dict]
        OpenAI tools 列表.
    """
    if category:
        schemas = [s for s in schemas if s.category == category]
    return [s.to_openai_function() for s in schemas]


def to_anthropic_tools(
    schemas: list[ToolSchema],
    category: str | None = None,
) -> list[dict[str, Any]]:
    """批量 ToolSchema → Anthropic tool use 列表."""
    if category:
        schemas = [s for s in schemas if s.category == category]
    return [s.to_anthropic_tool() for s in schemas]


def to_mcp_tools(
    schemas: list[ToolSchema],
    category: str | None = None,
) -> list[dict[str, Any]]:
    """批量 ToolSchema → MCP tools 列表."""
    if category:
        schemas = [s for s in schemas if s.category == category]
    return [s.to_mcp_tool() for s in schemas]


# ──────────────────────────────────────────────────────────────────
# JSON Schema 构造辅助
# ──────────────────────────────────────────────────────────────────


def p(
    type_: str,
    description: str = "",
    *,
    enum: list[Any] | None = None,
    items: dict[str, Any] | None = None,
    properties: dict[str, Any] | None = None,
    required: list[str] | None = None,
    default: Any = None,
    minimum: float | None = None,
    maximum: float | None = None,
) -> dict[str, Any]:
    """参数 Schema 构造辅助函数.

    减少手写 JSON Schema 的样板代码，提供类型安全。

    Examples
    --------
    >>> p("string", "证券代码")
    {"type": "string", "description": "证券代码"}

    >>> p("integer", "期限天数", enum=[1, 7, 14])
    {"type": "integer", "description": "期限天数", "enum": [1, 7, 14]}
    """
    result: dict[str, Any] = {"type": type_}
    if description:
        result["description"] = description
    if enum is not None:
        result["enum"] = enum
    if items is not None:
        result["items"] = items
    if properties is not None:
        result["properties"] = properties
    if required is not None:
        result["required"] = required
    if default is not None:
        result["default"] = default
    if minimum is not None:
        result["minimum"] = minimum
    if maximum is not None:
        result["maximum"] = maximum
    return result


__all__ = [
    "AuditLevel",
    "LatencyClass",
    "SideEffect",
    "ToolSchema",
    "p",
    "parse_rate_limit",
    "to_anthropic_tools",
    "to_mcp_tools",
    "to_openai_function",
    "to_openai_functions",
]
