"""AI 工具统一注册引导 —— 单一事实源（集成审计 2026-05-20 收敛）.

背景
====
89 个 AI 工具分布在 ``ai_tools/tools/`` 下 16 个模块 (DSH 迁移 2026-08-17:
rlhf 工具退役、rag 新增; 2026-08-19: intel_research 三只读工具), 每个模块有
``register_all(dispatcher)`` 把工具注册进全局 ``ToolRegistry`` 单例.

收敛前, 「该注册哪些模块」的清单在三个进程各写一份且互相漂移:

- ``ipc_dispatcher.install_handlers()`` —— 全部模块 (HFT Engine 进程, 完整)
- ``ai_tools.mcp_server._bootstrap_tools()`` —— 部分模块 (MCP 进程, 有缺口)
- ``run_ai_service.py`` —— 0 模块 (AI Service 进程, 注册表为空)

后果: Sprint 3-A / 4-A 新增的 ``kg.* / cf.* / ops.*`` 等工具
对 MCP 客户端不可见; AI Service 进程的注册表是空的.
详见 ``docs/AI_NATIVE_INTEGRATION_AUDIT_2026-05-20.md`` 发现 F1.

收敛后
======
两个入口 (HFT Engine 的 ``ipc_dispatcher`` 与 MCP Server) 全部调用本模块的
:func:`register_all_tools` (AI Service 的工具面已随 DSH 迁移退役, 不再直注册).
:data:`ALL_TOOL_MODULES` 是「该注册哪些工具模块」的**唯一定义点** ——
新增工具模块只改这一行, 各进程自动一致, 结构上杜绝再漂移.

红线对应
========
- **R1**: 本模块在 AI 域 (``ai_tools/``), 不 import 任何 HFT 域模块.
  ``ipc_dispatcher`` (HFT 域) import 本模块属既有的 HFT→AI 工具注册边
  (与既有 ``import ai_tools.tools.*`` 同性质); ``check_ai_isolation.py``
  的 ``AI_DOMAIN_ROOTS`` 已登记本文件.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("hx.ai_tools.bootstrap")

# ──────────────────────────────────────────────────────────────────
# 单一事实源: 所有 AI 工具模块
# ──────────────────────────────────────────────────────────────────

#: 全部 AI 工具模块 (新增工具模块在此追加一行即可, 两入口自动同步).
ALL_TOOL_MODULES: tuple[str, ...] = (
    "my_trader_pkg.ai_tools.tools.cash_management",
    "my_trader_pkg.ai_tools.tools.conditional",
    "my_trader_pkg.ai_tools.tools.after_hours",
    "my_trader_pkg.ai_tools.tools.market_data",
    "my_trader_pkg.ai_tools.tools.info",
    "my_trader_pkg.ai_tools.tools.risk_query",
    "my_trader_pkg.ai_tools.tools.trading",
    "my_trader_pkg.ai_tools.tools.research",
    "my_trader_pkg.ai_tools.tools.compliance",
    "my_trader_pkg.ai_tools.tools.ops",
    "my_trader_pkg.ai_tools.tools.ab_live",
    "my_trader_pkg.ai_tools.tools.kg",
    "my_trader_pkg.ai_tools.tools.rag",
    "my_trader_pkg.ai_tools.tools.cf",
    "my_trader_pkg.ai_tools.tools.lakehouse",
    "my_trader_pkg.ai_tools.tools.intel_research",
    "my_trader_pkg.ai_tools.tools.strategy_research",
)

#: 写工具模块 —— 其 ``register_all`` 形参 ``dispatcher: Any`` 无默认值,
#: 必须传入带 handler 属性的 dispatcher 才能绑定 handler.
#: 其余模块 ``register_all(dispatcher=None)`` 可空跑.
WRITE_TOOL_MODULES: frozenset[str] = frozenset(
    {
        "my_trader_pkg.ai_tools.tools.trading",
        "my_trader_pkg.ai_tools.tools.after_hours",
        "my_trader_pkg.ai_tools.tools.cash_management",
        "my_trader_pkg.ai_tools.tools.conditional",
    }
)


# ──────────────────────────────────────────────────────────────────
# 占位 dispatcher (MCP Server 进程无真实 CommandDispatcher)
# ──────────────────────────────────────────────────────────────────


class _StubHandler:
    """占位 handler —— 任意 ``on_*`` 方法都返回 not-executed 错误.

    写工具 (trading / cash_management / conditional / after_hours) 的
    ``register_all`` 需要一个带 handler 属性的 dispatcher 才能绑定 handler.
    在 MCP Server 进程里没有真实 ``CommandDispatcher``, 真实
    执行改走 IPC 转发 (见 ``MCPServer._handle_tools_call`` 的 ``prefer_ipc``
    分支), 因此占位 handler 本身不会被调用 —— 它只是让 schema 能注册.
    """

    def __getattr__(self, name: str) -> Any:
        async def _stub(*_a: Any, **_kw: Any) -> dict[str, Any]:
            return {
                "success": False,
                "error": ("stub_dispatcher_not_executed: 写工具实际执行应走 IPC 转发到 HFT Engine"),
            }

        return _stub


class StubDispatcher:
    """统一占位 dispatcher —— 满足全部 16 个工具模块 ``register_all`` 的属性需求.

    覆盖: ``trading`` (``_order_handler``) / ``cash_management`` 与
    ``after_hours`` (``_special_handler`` + ``_after_hours_manager``) /
    ``conditional`` (``_cond_order_manager``). 读工具忽略 dispatcher.
    """

    def __init__(self) -> None:
        self._order_handler = _StubHandler()
        self._special_handler = _StubHandler()
        self._risk_handler = _StubHandler()
        self._system_handler = _StubHandler()
        self._cond_order_manager: Any = None
        self._after_hours_manager: Any = None
        self._reverse_repo_manager: Any = None
        self._ipo_manager: Any = None
        self._funds_manager: Any = None


def build_stub_dispatcher() -> StubDispatcher:
    """构造占位 dispatcher, 供 MCP Server 进程注册工具 schema."""
    return StubDispatcher()


# ──────────────────────────────────────────────────────────────────
# 统一注册入口
# ──────────────────────────────────────────────────────────────────


def register_all_tools(
    dispatcher: Any,
    *,
    modules: tuple[str, ...] = ALL_TOOL_MODULES,
) -> dict[str, bool]:
    """把 ``modules`` 列出的工具模块全部注册到全局 ``ToolRegistry``.

    每个模块独立 ``try/except``: 单个模块注册失败只 ``log.warning``, 不影响
    其它模块 —— 与原 ``ipc_dispatcher.install_handlers`` 的逐模块容错语义一致.
    重复调用时各模块的 ``register()`` 会抛 "already registered", 同样被吞掉.

    Parameters
    ----------
    dispatcher :
        ``CommandDispatcher`` (HFT Engine 真实分发器) 或 :class:`StubDispatcher`
        (MCP 进程). 读工具忽略它; 写工具用它绑定 handler.
    modules :
        要注册的工具模块路径元组, 默认 :data:`ALL_TOOL_MODULES` 全部.
        调用方可传子集 (例: MCP ``include_write_tools=False`` 时排除写模块).

    Returns
    -------
    dict[str, bool]
        ``{module_path: 是否注册成功}``, 供调用方做启动期自检 / 日志.
    """
    results: dict[str, bool] = {}
    # 启动期 dispatcher 形态自检: Stub 允许 (AI/MCP 写路径走 IPC);
    # 真 HFT dispatcher 缺写工具属性则 WARN, 避免静默绑到不存在的 handler.
    is_stub = type(dispatcher).__name__ == "StubDispatcher"
    required_attrs = (
        "_order_handler",
        "_special_handler",
        "_cond_order_manager",
        "_after_hours_manager",
    )
    missing = [a for a in required_attrs if not hasattr(dispatcher, a)]
    if missing:
        logger.warning(
            "register_all_tools: dispatcher 缺少属性 %s (type=%s); 写工具家族可能运行期才暴露失败",
            missing,
            type(dispatcher).__name__,
        )
    elif is_stub:
        logger.info("register_all_tools: StubDispatcher — 写工具 schema 注册, 真执行应走 IPC")
    for mod_path in modules:
        try:
            mod = __import__(mod_path, fromlist=["register_all"])
            mod.register_all(dispatcher)
            results[mod_path] = True
        except Exception:
            # J57-13 (2026-09-22): 吞异常仅 WARNING → 升 ERROR。仍不阻断启动
            # (阻断属行为变更, 未纳入本修复, 登记于审计台账待裁决)。
            logger.error("AI 工具模块注册失败: %s", mod_path, exc_info=True)
            results[mod_path] = False
    ok = sum(1 for v in results.values() if v)
    failed = [m for m, v in results.items() if not v]
    if failed:
        # J57-13: 失败模块数显式入汇总 (此前 INFO 一行 "n/m 成功" 极易漏看),
        # ERROR 级让「工具面带病运行」在日志面可见; results 结构不变。
        logger.error(
            "AI 工具注册完成: %d / %d 模块成功, 失败 %d 个 (工具面部分缺失): %s",
            ok,
            len(results),
            len(failed),
            failed,
        )
    else:
        logger.info("AI 工具注册完成: %d / %d 模块成功", ok, len(results))
    return results


__all__ = [
    "ALL_TOOL_MODULES",
    "WRITE_TOOL_MODULES",
    "StubDispatcher",
    "build_stub_dispatcher",
    "register_all_tools",
]
