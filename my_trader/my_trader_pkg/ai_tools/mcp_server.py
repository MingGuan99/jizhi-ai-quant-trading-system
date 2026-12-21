"""MCP (Model Context Protocol) Server (Phase 1 S1.5, 2026-05-15).

通过 stdio JSON-RPC 2.0 把已注册到 ``ai_tools.ToolRegistry`` 的工具暴露给:

- Claude Desktop / Cursor / 任意 MCP 客户端
- 第三方 LLM Provider 网关

部署模式
========
**Phase 1**: AI Service 进程 (``run_ai_service.py``) 内嵌或作为独立子进程拉起.
**Phase 2**: 可独立部署, 通过 ``MT_AI_SOCKET`` 连接 HFT Engine 的 AIIPCServer.

启动方式
========
::

    # 嵌入式 (推荐, Phase 1 默认): AI Service 拉起 stdio server
    python -m ai_tools.mcp_server

    # MCP 客户端 (Claude Desktop) 配置:
    #   {"command": "python", "args": ["-m", "ai_tools.mcp_server"]}

红线对应
========
- **R1**: 本模块 **绝不** import ``nautilus_trader`` / ``bridge_actor`` / 任何 HFT 域模块
  (``check_ai_isolation.py`` 守卫扫描)
- **R2**: 所有工具调用通过 ``AIIPCClient.invoke_tool`` → HFT Engine → 真实路径,
  MCP server 进程崩溃 / 异常 **不影响** HFT
- **R3**: MCP 工具调用透传 ``instrument_id``, 通道由 venue_router 决定; 不接受 channel hint

协议要点
========
- JSON-RPC 2.0 framed by newline (NDJSON, 与 ai_bridge 风格一致)
- Methods: ``initialize`` / ``tools/list`` / ``tools/call`` / ``notifications/initialized``
- MCP 协议版本: 2024-11-05 (latest as of 2026-05)
- 工具 schema 通过 ``ToolSchema.to_mcp_tool()`` 自动生成
- ``annotations.readOnlyHint`` / ``destructiveHint`` 让 MCP 客户端正确展示风险标签
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import json
import logging
import math
import os
import sys
import threading
from typing import Any

logger = logging.getLogger("hx.ai_tools.mcp_server")

# MCP 协议常量
MCP_PROTOCOL_VERSION: str = "2024-11-05"
MCP_SERVER_NAME: str = "hx-ai-tools"
MCP_SERVER_VERSION: str = "0.1.0"

# JSON-RPC 错误码 (https://www.jsonrpc.org/specification#error_object)
ERR_PARSE: int = -32700
ERR_INVALID_REQUEST: int = -32600
ERR_METHOD_NOT_FOUND: int = -32601
ERR_INVALID_PARAMS: int = -32602
ERR_INTERNAL: int = -32603
# A-008: initialize 握手未完成 / 令牌不匹配
ERR_SERVER_NOT_INITIALIZED: int = -32002
ERR_UNAUTHORIZED: int = -32001

# 停机时等待已接收请求完成的上限。超时后取消协程，避免坏掉的工具调用
# 阻塞研究 registry 与 IPC 的最终收口。
_DISPATCH_DRAIN_TIMEOUT_SECONDS: float = 5.0
_DISPATCH_CANCEL_GRACE_SECONDS: float = 0.1


class _McpUnauthorized(Exception):
    """initialize 令牌不匹配 (A-008, 由 _dispatch 映射为 -32001)."""


# ──────────────────────────────────────────────────────────────────
# JSON-RPC 帧
# ──────────────────────────────────────────────────────────────────


def _make_response(req_id: Any, result: Any) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _make_error(req_id: Any, code: int, message: str, data: Any = None) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


# ──────────────────────────────────────────────────────────────────
# JSON 安全出包 (非有限浮点不得直出非法 JSON)
# ──────────────────────────────────────────────────────────────────

#: 降级事实的保留键 —— 仅在结果命中非有限值时出现 (下划线前缀与业务键命名空间隔离)。
JSON_SAFETY_KEY: str = "_json_safety"


def _quality_fact(paths: list[str]) -> dict[str, Any]:
    """非有限值降级事实 (同一份事实进 content.text 与 structuredContent)."""
    return {
        "policy": "non_finite_to_null",
        "replaced": len(paths),
        "paths": paths,
        "note": (
            f"结果含 {len(paths)} 个非有限浮点 (NaN/±Infinity)，已按 JSON null(未知) 输出；"
            "未补 0、未字符串化、未重跑工具。"
        ),
    }


def _sanitize_non_finite(value: Any, path: str, hits: list[str]) -> Any:
    """把结果树**任意嵌套位置**的非有限浮点 (NaN/±Infinity) 换成 JSON null.

    只认 ``float``: 无法安全序列化的其它类型**不做**字符串化掩盖, 交由调用方走
    受控错误帧。无命中时**原样返回** (不改值/不改结构/不动身份), 正常结果语义不变。
    """
    if isinstance(value, float):
        if math.isfinite(value):
            return value
        hits.append(path)
        return None
    if isinstance(value, dict):
        out: dict[Any, Any] | None = None
        for key, item in value.items():
            safe_key = key
            if isinstance(key, float) and not math.isfinite(key):
                # 非有限浮点做键同样拼不出合法 JSON ⇒ 显式换为其 repr 字符串
                hits.append(f"{path}.<key>")
                safe_key = repr(key)
            safe_item = _sanitize_non_finite(item, f"{path}.{key}", hits)
            if (safe_key is not key or safe_item is not item) and out is None:
                out = dict(value)
                if safe_key is not key:
                    del out[key]
            if out is not None:
                out[safe_key] = safe_item
        return value if out is None else out
    if isinstance(value, (list, tuple)):
        out_list: list[Any] | None = None
        for i, item in enumerate(value):
            safe_item = _sanitize_non_finite(item, f"{path}[{i}]", hits)
            if safe_item is not item and out_list is None:
                out_list = list(value)
            if out_list is not None:
                out_list[i] = safe_item
        return value if out_list is None else out_list
    return value


def _sanitize_result(result: Any) -> tuple[Any, list[str]]:
    """结果载荷净化入口: 返回 ``(净化后载荷, 命中路径列表)``。"""
    hits: list[str] = []
    return _sanitize_non_finite(result, "$", hits), hits


def _json_safety_error(name: str, reason: str, hits: list[str]) -> dict[str, Any]:
    """受控错误帧: 结果无法安全表达为合法 JSON 时的统一出口 (isError=True).

    与正常帧同构 —— 同样带可解析的 content.text 与 structuredContent, 二者内容
    一致; 只报「出包失败」这一事实, 不重跑工具、不伪造工具结论。
    """
    detail = {
        "success": False,
        "status": "serialization_error",
        "error": f"tool {name!r} 结果无法安全序列化: {reason}",
        "non_finite_paths": list(hits),
    }
    return {
        "content": [
            {"type": "text", "text": json.dumps(detail, ensure_ascii=False, allow_nan=False)}
        ],
        "isError": True,
        "structuredContent": detail,
    }


# ──────────────────────────────────────────────────────────────────
# 工具注册引导
# ──────────────────────────────────────────────────────────────────


def _bootstrap_tools(*, include_write_tools: bool = True) -> None:
    """在 MCP server 启动时把全部 AI 工具注册到 ToolRegistry.

    收敛说明 (集成审计 2026-05-20)
    =============================
    收敛前本函数硬编码只注册部分工具模块, 与 ``ipc_dispatcher`` 长期漂移 ——
    Sprint 3-A / 4-A 新增的 ``kg.* / cf.* / ops.*`` 等工具对 MCP
    客户端不可见. 现统一走 ``ai_tools.bootstrap`` (与 HFT Engine / AI Service 同源,
    见 ``docs/AI_NATIVE_INTEGRATION_AUDIT_2026-05-20.md`` 发现 F1).

    Parameters
    ----------
    include_write_tools : bool
        是否注册写工具 (``trading`` / ``after_hours`` / ``cash_management`` /
        ``conditional`` —— 其 ``register_all`` 需要 dispatcher). ``True`` 时用
        ``StubDispatcher`` 注册 schema; 实际执行由 ``MCPServer._handle_tools_call``
        的 ``prefer_ipc`` 分支转发到 HFT Engine, 占位 handler 不会被调用.
        ``False`` 时仅注册读工具模块.
    """
    from my_trader_pkg.ai_tools.bootstrap import (
        ALL_TOOL_MODULES,
        WRITE_TOOL_MODULES,
        build_stub_dispatcher,
        register_all_tools,
    )

    if include_write_tools:
        modules = ALL_TOOL_MODULES
    else:
        modules = tuple(m for m in ALL_TOOL_MODULES if m not in WRITE_TOOL_MODULES)
    register_all_tools(build_stub_dispatcher(), modules=modules)

    # A-016: MCP 进程装配 ai_decision 审计钩子 —— IPC 断开时本地回退分支的
    # 读工具调用此前无审计留痕 (装配点此前仅 ipc_dispatcher / run_ai_service).
    try:
        from my_trader_pkg.ai_tools.audit import install_ai_audit_hook

        install_ai_audit_hook()
    except Exception:
        logger.warning("MCP server: ai_decision 审计钩子装配失败", exc_info=True)


# ──────────────────────────────────────────────────────────────────
# MCP Server
# ──────────────────────────────────────────────────────────────────


def _effective_mcp_role() -> str:
    """MCP 进程对 HFT 的固定 caller_role (与 main 装配同源).

    债-18 (2026-09-14): 旧默认 ``trader``(最高执行权) fail-open → research(最小权只读)。
    信任边界专项 (2026-09-15, F-3): **env 派生角色一律 research** —— 威胁模型是
    本机任意进程可 spawn 并任意设 env, 任何 env 门(含 token: token 亦来自 spawn
    者 env, 客户端只是把同一个 env 值交回来, 自比自恒过)都能被同一攻击面绕过,
    故角色提升**只允许**走受信装配代码内显式构造 ``MCPServer(caller_role=...)``
    (dsh cordis / run_ai_service 等受信装配面)。``MT_MCP_AUTH_TOKEN`` 仅保留
    initialize 握手鉴权语义(决定谁能使用本 MCP 实例), 不再作为角色提升门。
    dsh 生产装配显式设 research, 零破坏。
    """
    explicit = (os.environ.get("MT_MCP_CALLER_ROLE") or "").strip()
    if explicit and explicit != "research":
        logger.warning(
            "MCP server: env 角色 %r 不可信(本机任意进程可设 env), 一律钳到 research; "
            "角色提升须走受信装配代码内显式构造 MCPServer(caller_role=...)",
            explicit,
        )
    return "research"


def _filter_reachable_tools(
    tools: list[dict[str, Any]],
    registry: Any,
    role: str,
) -> list[dict[str, Any]]:
    """XA-008 (2026-08-16): rbac_scope 非空且不含本进程角色的工具对 MCP 是
    死路 (HFT 白名单封死 admin, 批准后执行也必 rbac_denied) —— 过滤掉, 不向
    LLM 展示永远无法闭环的能力面."""
    out: list[dict[str, Any]] = []
    for t in tools:
        name = t.get("name", "")
        getter = getattr(registry, "get_schema", None)
        schema = getter(name) if getter is not None else None
        scope = list(getattr(schema, "rbac_scope", None) or []) if schema is not None else []
        if scope and role not in scope:
            logger.info(
                "MCP tools/list 过滤不可达工具 %s (rbac_scope=%s, mcp_role=%s)",
                name,
                scope,
                role,
            )
            continue
        out.append(t)
    return out


def _filter_research_readonly(
    tools: list[dict[str, Any]],
    registry: Any,
) -> list[dict[str, Any]]:
    """DSH 迁移 (2026-08-17): research 角色只读工具面 —— 研究侧 MCP 出口只
    暴露 side_effect=read 的工具. 写工具不进入 LLM 可见能力面, 且 tools/call
    侧二次拦截, 双保险 (研究机不在交易网段、MT_MCP_FORWARD_IPC=0)."""
    out: list[dict[str, Any]] = []
    for t in tools:
        name = t.get("name", "")
        getter = getattr(registry, "get_schema", None)
        schema = getter(name) if getter is not None else None
        side_effect = getattr(schema, "side_effect", "read") if schema is not None else "read"
        if side_effect != "read":
            logger.info(
                "MCP tools/list 过滤非只读工具 %s (side_effect=%s, role=research)",
                name,
                side_effect,
            )
            continue
        out.append(t)
    return out


class MCPServer:
    """MCP stdio server.

    生命周期
    --------
    1. 启动 → 注册工具 → (可选) 连接 HFT IPC
    2. 读 stdin 一行 = 一个 JSON-RPC 请求
    3. 路由到 ``_handle_<method>`` → 写响应到 stdout
    4. ``shutdown`` → 关闭 IPC client

    线程模型
    --------
    单 asyncio 事件循环; stdin 由守护读取线程桥接到事件循环，stdout 异步写出.
    """

    def __init__(
        self,
        *,
        forward_via_ipc: bool = True,
        ipc_socket_path: str | None = None,
        caller_role: str | None = None,
    ) -> None:
        self._forward_ipc = bool(forward_via_ipc)
        self._ipc_socket_path = ipc_socket_path
        self._caller_role = caller_role
        self._ipc_client: Any | None = None
        self._stop = asyncio.Event()
        self._stdin_lock = asyncio.Lock()
        self._stdout_lock = asyncio.Lock()
        self._initialized = False
        self._dispatch_tasks: set[asyncio.Task] = set()  # 防御性初始化：防 GC 取消
        self._stdin_read_future: asyncio.Future[Any] | None = None
        self._stdin_reader_thread: threading.Thread | None = None
        self._shutdown_lock = asyncio.Lock()
        self._shutdown_complete = False

    def _server_role(self) -> str:
        """本服务器实例生效角色: 构造显式传参优先, 否则按 env 收敛规则.

        债-18 (2026-09-14): 旧实现 tools/list 与 tools/call 拦截处每次直读
        _effective_mcp_role()(env), 与构造传入的 caller_role 双源 —— env 无
        token 时(新收敛默认 research)会把显式构造的 admin/agent 服务器误当
        research 拦截(测试与 IPC 装配均踩)。统一为实例级单源。
        """
        return self._caller_role or _effective_mcp_role()

    # ── 启动 / 关闭 ─────────────────────────────────────────────────

    async def start(self) -> None:
        _bootstrap_tools(include_write_tools=True)
        # _dispatch_tasks 已在 __init__ 中初始化，此处不再重复
        if self._forward_ipc:
            try:
                from my_trader_pkg.ipc.ai_bridge import AIIPCClient

                self._ipc_client = AIIPCClient(
                    socket_path=self._ipc_socket_path,
                    caller_role=self._caller_role,
                    source="ai",
                )
                await self._ipc_client.connect(timeout=5.0)
                logger.info("MCP server: 已连接 HFT IPC")
            except Exception as e:
                logger.warning("MCP server: 连接 HFT IPC 失败 (%s); 本地模式继续", e)
                self._ipc_client = None
        logger.info(
            "MCP server: 启动完成 (forward_ipc=%s, ipc_connected=%s)",
            self._forward_ipc,
            self._ipc_client is not None and getattr(self._ipc_client, "is_connected", False),
        )

    async def shutdown(self) -> None:
        """停止接收、排空派发任务、关闭研究 registry，最后关闭 IPC。"""
        async with self._shutdown_lock:
            if self._shutdown_complete:
                return
            await self._shutdown_impl()
            self._shutdown_complete = True

    async def _shutdown_impl(self) -> None:
        self._stop.set()
        stdin_read = self._stdin_read_future
        self._stdin_read_future = None
        if stdin_read is not None and not stdin_read.done():
            stdin_read.cancel()
        # readline 运行在 daemon 线程中，取消 asyncio future 后不再保留线程池
        # worker；底层阻塞的系统调用无法强制中断，线程由进程退出回收。
        self._stdin_reader_thread = None

        tasks = {task for task in self._dispatch_tasks if not task.done()}
        if tasks:
            done, pending = await asyncio.wait(
                tasks,
                timeout=_DISPATCH_DRAIN_TIMEOUT_SECONDS,
            )
            if done:
                await asyncio.gather(*done, return_exceptions=True)
            if pending:
                logger.warning(
                    "MCP server: dispatch 任务排空超时（%.1fs），取消剩余任务",
                    _DISPATCH_DRAIN_TIMEOUT_SECONDS,
                )
                for task in pending:
                    task.cancel()
                cancelled, still_pending = await asyncio.wait(
                    pending,
                    timeout=_DISPATCH_CANCEL_GRACE_SECONDS,
                )
                if cancelled:
                    await asyncio.gather(*cancelled, return_exceptions=True)
                if still_pending:
                    logger.error(
                        "MCP server: %d 个 dispatch 任务拒绝取消，隔离后继续关闭",
                        len(still_pending),
                    )
                    self._dispatch_tasks.difference_update(still_pending)
            self._dispatch_tasks.difference_update(tasks)

        # research.close_registry() 是同步 owner；派发任务已完成/取消后再调用，
        # 使其在途计数归零，且不会在 registry 关闭后继续启动新研究调用。
        try:
            from my_trader_pkg.ai_tools.tools.research import close_registry

            close_registry()
        except Exception:
            logger.exception("MCP server: 研究 registry 关闭失败")

        if self._ipc_client is not None:
            with contextlib.suppress(Exception):
                await self._ipc_client.close()
            self._ipc_client = None

    # ── 主循环 ───────────────────────────────────────────────────────

    async def _read_stdin_line(self) -> str:
        """在线程池外读取 stdin，取消等待不会遗留非守护 executor 线程。"""
        loop = asyncio.get_running_loop()
        result: asyncio.Future[str] = loop.create_future()

        def deliver(callback: Any, value: Any) -> None:
            if loop.is_closed():
                return

            def apply() -> None:
                if not result.done():
                    callback(result, value)

            try:
                loop.call_soon_threadsafe(apply)
            except RuntimeError:
                # 事件循环可能恰在进程退出时关闭；守护线程无需再回传结果。
                return

        def read() -> None:
            try:
                line = sys.stdin.readline()
            except BaseException as exc:
                deliver(asyncio.Future.set_exception, exc)
            else:
                deliver(asyncio.Future.set_result, line)

        reader = threading.Thread(
            target=read,
            name="mcp-stdin-reader",
            daemon=True,
        )
        self._stdin_reader_thread = reader
        self._stdin_read_future = result
        reader.start()
        try:
            return await result
        finally:
            if self._stdin_read_future is result:
                self._stdin_read_future = None
            if self._stdin_reader_thread is reader and not reader.is_alive():
                self._stdin_reader_thread = None

    async def serve_stdio(self) -> None:
        """主循环: 从 stdin 读 NDJSON, 路由到 method handler, 回 stdout."""
        while not self._stop.is_set():
            try:
                line = await self._read_stdin_line()
            except asyncio.CancelledError:
                logger.info("MCP server: stdin 读取已取消，退出")
                break
            except Exception:
                logger.exception("MCP server: stdin 读取失败")
                break
            if not line:
                logger.info("MCP server: stdin EOF, 退出")
                break
            if self._stop.is_set():
                logger.info("MCP server: 已请求停机，停止接收新请求")
                break
            line = line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError as e:
                await self._write(_make_error(None, ERR_PARSE, f"parse_error: {e}"))
                continue
            # P0-T4-02 修复：保存 task 引用防 GC 取消
            task = asyncio.create_task(self._dispatch(req))
            self._dispatch_tasks.add(task)
            task.add_done_callback(self._dispatch_tasks.discard)

    async def _dispatch(self, req: dict[str, Any]) -> None:
        method = str(req.get("method", ""))
        req_id = req.get("id")
        params = req.get("params") or {}

        if (
            method != "initialize"
            and not self._initialized
            and not method.startswith("notifications/")
        ):
            # A-008: MCP 协议要求 initialize 握手先行 (原实现 _initialized 只写
            # 不查, 任意连接方跳过握手即可 tools/list / tools/call);
            # 通知类消息无响应通道, 静默丢弃不写错误帧
            await self._write(
                _make_error(
                    req_id,
                    ERR_SERVER_NOT_INITIALIZED,
                    "server not initialized: 请先完成 initialize 握手",
                )
            )
            return

        handler = self._method_table().get(method)
        if handler is None:
            if method.startswith("notifications/"):
                # 通知类消息 (无 id 无响应), 静默确认
                logger.debug("MCP notification: %s", method)
                return
            await self._write(
                _make_error(req_id, ERR_METHOD_NOT_FOUND, f"method not found: {method!r}")
            )
            return

        try:
            result = await handler(params)
            if req_id is not None:
                await self._write(_make_response(req_id, result))
        except _McpUnauthorized as e:
            await self._write(_make_error(req_id, ERR_UNAUTHORIZED, str(e)))
        except Exception as e:
            logger.exception("MCP method %s 异常", method)
            await self._write(_make_error(req_id, ERR_INTERNAL, str(e)))

    def _method_table(self) -> dict[str, Any]:
        return {
            "initialize": self._handle_initialize,
            "ping": self._handle_ping,
            "tools/list": self._handle_tools_list,
            "tools/call": self._handle_tools_call,
        }

    # ── Method handlers ─────────────────────────────────────────────

    async def _handle_initialize(self, params: dict[str, Any]) -> dict[str, Any]:
        # A-008: 可选共享令牌鉴权 —— 配置 MT_MCP_AUTH_TOKEN 后, initialize 必须
        # 携带匹配 token (常量时间比较); 未配置时维持无令牌握手 (向后兼容).
        # AR-09: compare_digest 对非 ASCII str 抛 TypeError → 漂移成 ERR_INTERNAL;
        # 统一走 UTF-8 bytes 比较 (常量时间语义不变, 兼容任意 Unicode token).
        token = os.environ.get("MT_MCP_AUTH_TOKEN", "").strip()
        if token:
            given = str(params.get("token") or "")
            if not hmac.compare_digest(token.encode("utf-8"), given.encode("utf-8")):
                raise _McpUnauthorized("initialize token 不匹配")
        self._initialized = True
        return {
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {
                "tools": {"listChanged": False},
                "logging": {},
            },
            "serverInfo": {
                "name": MCP_SERVER_NAME,
                "version": MCP_SERVER_VERSION,
            },
        }

    async def _handle_ping(self, _params: dict[str, Any]) -> dict[str, Any]:
        return {}

    async def _handle_tools_list(self, _params: dict[str, Any]) -> dict[str, Any]:
        from my_trader_pkg.ai_tools.registry import get_tool_registry

        reg = get_tool_registry()
        role = self._server_role()
        # XA-008 (2026-08-16): rbac_scope 非空且不含本 MCP 进程角色 (MT_MCP_CALLER_ROLE,
        # 默认 trader) 的工具对 MCP 是死路 —— 批准也执行不了, 不得出现在 tools/list,
        # 避免 LLM 看到无法闭环的能力面 (如 admin-scoped 的 ops/ab/compliance 工具).
        tools = _filter_reachable_tools(reg.to_mcp_tools(), reg, role)
        # DSH 迁移 (2026-08-17): research 角色只读工具面 (研究侧 dsh 出口).
        if role == "research":
            tools = _filter_research_readonly(tools, reg)
        return {"tools": tools}

    async def _handle_tools_call(self, params: dict[str, Any]) -> dict[str, Any]:
        name = str(params.get("name", "")).strip()
        if not name:
            raise ValueError("tools/call: missing 'name'")
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            raise ValueError("tools/call: 'arguments' must be object")

        from my_trader_pkg.ai_tools.registry import get_tool_registry

        reg = get_tool_registry()
        schema = reg.get_schema(name)
        if schema is None:
            raise ValueError(f"unknown tool: {name!r}")

        # DSH 迁移 (2026-08-17): research 角色 tools/call 二次拦截 —— 即便
        # tools/list 被绕过, 写工具也在此 fail-closed 拒绝 (双保险).
        if self._server_role() == "research" and getattr(schema, "side_effect", "read") != "read":
            logger.critical(
                "MCP server: research 角色调用非只读工具 %s 被拒 (side_effect=%s)",
                name,
                getattr(schema, "side_effect", "read"),
            )
            return {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            {
                                "success": False,
                                "error": f"rbac_denied: research 角色仅可调用只读工具, "
                                f"tool {name!r} side_effect={getattr(schema, 'side_effect', 'read')}",
                            },
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    },
                ],
                "isError": True,
            }

        # 写工具 (hft_path / destructive) 优先走 IPC 转发, 保证审计链统一;
        # XA-027 (2026-08-16): require_confirmation 工具本地回退必被 C-A1 拒,
        # 无论 latency_class 一律转发 (conditional_cancel 降为 ai_decision 后
        # 仍须走 HFT 审批链, 不因元数据修正被本地回退误拒).
        side_effect = getattr(schema, "side_effect", "read")
        latency_class = getattr(schema, "latency_class", "ai_decision")
        prefer_ipc = (
            self._forward_ipc
            and self._ipc_client is not None
            and getattr(self._ipc_client, "is_connected", False)
            and (
                side_effect != "read"
                or latency_class == "hft_path"
                # DQ-XTA-7 (2026-08-19 用户裁决实施): 快照读口 (资金/账户查询)
                # 也须走引擎侧 IPC 转发 —— 本进程 PA 无任何资金写入方, 本地执行
                # 恒空 (fund_ready=false); 引擎侧才有真实数据。IPC 未连时回退本地
                # 诚实空结果 (DQ-XTA-6 护栏保证不造假)。
                or latency_class == "read_snapshot"
                or getattr(schema, "require_confirmation", False)
            )
        )

        if prefer_ipc:
            assert self._ipc_client is not None  # prefer_ipc 已含 is not None 判断
            result = await self._ipc_client.invoke_tool(
                name,
                trace_id=params.get("trace_id"),
                **arguments,
            )
        elif getattr(schema, "require_confirmation", False):
            # 对抗性核查修复 (2026-07-12, 对齐 ipc/ai_bridge.py C-A1): 本地回退
            # 分支裸调 registry.invoke, 它只校验 rbac/限流、不读
            # require_confirmation、不路由 ApprovalGate. MCP 进程内 compliance/
            # ops/ab 等 destructive 工具是真实单例 (非 StubDispatcher 占位),
            # IPC 断开 + admin 角色即可绕过审批队列直接执行
            # (如 remove_compliance_limit 放开风控限额). 需审批工具在本进程
            # 无 ApprovalGate → fail-closed 拒绝, 只能经 IPC 走 HFT 端审批链.
            logger.critical(
                "MCP server: 工具 %s 需人工审批, 但本地回退分支无 ApprovalGate, "
                "fail-closed 拒绝 (对齐 C-A1; forward_ipc=%s, ipc_connected=%s)",
                name,
                self._forward_ipc,
                self._ipc_client is not None and getattr(self._ipc_client, "is_connected", False),
            )
            result = {
                "success": False,
                "error": (
                    f"工具 {name} 需人工审批, 但 MCP 本地回退分支未接 "
                    f"ApprovalGate — fail-closed 拒绝; 请经 IPC 转发到 "
                    f"HFT Engine 审批链执行"
                ),
            }
        else:
            result = await reg.invoke(
                name,
                source="ai",
                caller_role=self._caller_role,
                **arguments,
            )

        # 非有限值闸口 (2026-10-15 修复): NaN/±Infinity 一旦落进 stdout 的 JSON-RPC
        # 帧, 整行响应即含非法 JSON 常量, 客户端严格解析失败 —— 破坏的是响应协议本身。
        # 出包前净化: 命中的值换成 JSON null(未知), 并在载荷内落显式质量事实;
        # content.text 与 structuredContent 同源同策略, 不补 0、不字符串化、不重跑工具。
        payload, non_finite = _sanitize_result(result)
        if non_finite and (not isinstance(payload, dict) or JSON_SAFETY_KEY in payload):
            # 载荷非 dict / 保留键已占用 ⇒ 无法在不改业务结构的前提下携带质量事实:
            # 降为可解析的受控错误 (仍带原请求 id, 仍不重跑工具)。
            logger.error(
                "MCP server: 工具 %s 结果命中 %d 个非有限值, 载荷无法携带质量事实, "
                "降级为受控错误帧",
                name,
                len(non_finite),
            )
            return _json_safety_error(
                name, "payload shape cannot carry the non-finite safety fact", non_finite
            )

        # MCP 期望 content 数组 (text / json) + isError 标志
        # 债-21: pending(待人工审批)不是错误 —— 标 isError 会诱导 LLM 重试
        # 堆积重复审批(人批逐条执行=重复真单); 只对真错误标 isError。
        # 净化不改判工具结论: 状态仍按工具自身成败/待审批如实透传。
        is_error = not bool(result.get("success", True)) and result.get("status") != "pending"

        if non_finite:
            payload = {**payload, JSON_SAFETY_KEY: _quality_fact(non_finite)}

        try:
            text = json.dumps(payload, ensure_ascii=False, allow_nan=False)
        except (TypeError, ValueError) as e:
            # 结果含 json 无法表达的类型: 不字符串化掩盖, 也不静默丢帧 —— 受控错误。
            logger.error("MCP server: 工具 %s 结果无法安全序列化 (%s)", name, e)
            return _json_safety_error(name, f"not JSON serializable: {e}", non_finite)

        return {
            "content": [
                {
                    "type": "text",
                    "text": text,
                },
            ],
            "isError": is_error,
            "structuredContent": payload,
        }

    # ── stdout 写 (单写锁) ──────────────────────────────────────────

    async def _write(self, msg: dict[str, Any]) -> None:
        try:
            line = json.dumps(msg, ensure_ascii=False, allow_nan=False) + "\n"
        except (TypeError, ValueError) as exc:
            # 写帧边界兜底 (2026-10-15): 绝不因载荷异常丢帧或悬挂请求 —— 降级为
            # 可解析的受控错误帧, 并保留原请求 id 供客户端对账。
            logger.error("MCP server: 响应帧序列化失败, 降级为受控错误帧 (%s)", exc)
            fallback = _make_error(
                msg.get("id"), ERR_INTERNAL, f"response_serialization_error: {exc}"
            )
            line = json.dumps(fallback, ensure_ascii=False, allow_nan=False) + "\n"
        async with self._stdout_lock:
            try:
                sys.stdout.write(line)
                sys.stdout.flush()
            except Exception:
                logger.exception("MCP server: stdout 写失败")


# ──────────────────────────────────────────────────────────────────
# 入口
# ──────────────────────────────────────────────────────────────────


async def _amain() -> int:
    # 路径注入
    cur = os.path.dirname(os.path.abspath(__file__))
    root = os.path.dirname(cur)  # → python/
    repo = os.path.dirname(root)  # → my_trader/
    for p in (repo, root):
        if p not in sys.path:
            sys.path.insert(0, p)

    # Windows GBK → UTF-8
    try:
        sys.stdin.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    except (AttributeError, OSError):
        logger.debug("stdio 重配置 UTF-8 失败, 沿用原编码继续: stdin=%r", sys.stdin, exc_info=True)
        pass

    # 日志走 stderr, 不污染 stdout (JSON-RPC 通道)
    logging.basicConfig(
        level=os.environ.get("MT_WEB_LOG_LEVEL", "INFO"),
        format="[%(asctime)s] [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stderr,
    )

    forward_ipc = os.environ.get("MT_MCP_FORWARD_IPC", "1") != "0"
    socket_path = os.environ.get("MT_AI_SOCKET", "") or None
    caller_role = _effective_mcp_role()

    server = MCPServer(
        forward_via_ipc=forward_ipc,
        ipc_socket_path=socket_path,
        caller_role=caller_role,
    )
    try:
        await server.start()
        await server.serve_stdio()
    finally:
        await server.shutdown()
    return 0


def main() -> int:
    try:
        return asyncio.run(_amain())
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
