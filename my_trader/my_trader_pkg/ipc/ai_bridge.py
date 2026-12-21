"""AI Service ↔ HFT Engine IPC 桥接（Phase 1 S1.0, 2026-05-14）.

定位
----
AI Service 进程是"AI 域"的入口（``run_ai_service.py``）。它**绝不**直接持有
NautilusTrader 对象, **绝不**与 HFT 热路径共享地址空间. 所有"AI → 系统"调用
通过本模块定义的 ``AIIPCClient`` 投递到 HFT Engine 内的 ``AIIPCServer``,
后者将命令转发到 ``CommandDispatcher`` → ``PreTradeRiskPipeline`` → 当前激活
通道(华鑫 / xtquant).

设计取舍
--------
- **NDJSON over UDS / Windows TCP**: 与 ``ipc/strategy_*.py`` 风格一致, 容易调试.
- **协议号 + min_peer_version**: 与 ``strategy_protocol.py`` 同一套握手模式.
- **AI Service ↔ HFT 用独立 socket** (``MT_AI_SOCKET``), 与 ``MT_IPC_STRATEGY_SOCKET``
  物理隔离 —— 避免 AI 推理流量抢占 Strategy IPC 通道.
- **入口 RBAC + 速率限制**: AI 域上来的命令在 ``AIIPCServer`` 解包阶段就过
  ``ToolRegistry.invoke(source="ai", caller_role=...)``, 复用注册表的限速器.
  ``source`` / ``caller_role`` 是客户端自报字段, 服务端不裸信任: 生产装配
  (``run_hft_engine``) 注入 ``invoke_source_allowlist`` /
  ``invoke_caller_role_allowlist`` 白名单, 非白名单身份 fail-closed 拒绝
  (H3-001, 2026-08-16) —— 被攻陷的 AI 进程最多以白名单内角色调用工具,
  无法自报 admin 绕过工具层 RBAC / rate_limit.

红线对应 (AI_NATIVE_PLATFORM_ARCHITECTURE.md §3.5)
=================================================
- **R1 HFT 延迟**: AI IPC **不在** ``run_hft_engine.py`` 的 tick 路径里;
  Server 在 BridgeActor 同一进程内但通过 asyncio 事件循环异步调度,
  与 NT MessageBus 互不阻塞.
- **R2 进程隔离**: Server / Client 跨进程, AI Service 崩溃不影响 HFT.
- **R3 双通道**: AI 命令永不指定通道, 全部经 ``venue_router`` 路由.

阶段限制
--------
- 已实现命令: ``invoke_tool`` / ``health_check`` / ``subscribe_event``
  (HFT → AI 事件推送, 2026-07-12); ``execute_approved`` (Web 人审后转发
  HFT 真执行, 2026-07-13).
  历史命令 ``run_agent`` / ``reload_llm_credentials`` 及其宿主 —— AI Service
  进程内的 Agent 触发 server (19882) —— 已随 DSH 迁移 (#3571, 2026-08-17)
  删除装配后于清偿 PR 整体移除: 生产构造点只剩 ``run_hft_engine`` 的
  工具 server。
  **故意不做** IPC ``approve_pending``: 批准权必须留在 Web JWT ``require_admin``,
  避免被攻陷的 AI 进程靠自报 ``caller_role`` 自批自下单.
  ``execute_approved`` 服务端强制 ``source == "human"`` (H3-002, 2026-08-16):
  AI 通道客户端 (source="ai") 无法触发已批准记录的 IPC 真执行.
- **已启用 SO_PEERCRED 对等身份验证**（P0-01, 2026-06-10）；**Phase 2 连接级
  HMAC 挑战-响应已落地**（2026-07-13）: hello_ack 带 challenge → client
  ``ai_auth`` 回 hmac_response；复用 ``ipc.messages`` 密钥原语。生产无密钥
  fail-closed；dev 无密钥可跳过（``MT_IPC_REQUIRE_HMAC=1`` 可收紧）。
- 不持久化命令 journal (S1.7 审计接入后用 ``ai_decision.jsonl``).

事件推送语义 (subscribe_event, 2026-07-12)
------------------------------------------
- Client 发 ``subscribe_event`` (payload.topics: list[str], 空 = 全部) →
  Server 回 ``subscribe_ack``; 之后 Server 侧任何 ``publish_event(topic, data)``
  会向所有匹配订阅的连接推 ``event`` 帧 (correlation_id=None).
- **fire-and-forget**: 事件不持久化、不重放; 断线期间的事件永久丢失
  (审计权威源是 ``ai_decision.jsonl`` / WORM, 事件通道只做低延迟通知).
- **慢消费者保护**: 单连接推送 drain 超过 2s 视为背压, 丢弃该帧并计数;
  绝不让一个卡死的 AI 订阅方阻塞 HFT 进程的发布路径.
- Client 断线重连 (``connect()``) 自动重发订阅, 上层无感.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac as hmac_mod
import json
import logging
import os
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.common.serialization import _safe_json_default
from my_trader_pkg.env_utils import env_int, env_str
from my_trader_pkg.common.tracing import use_trace_id

from my_trader_pkg.ipc.socket_utils import _enable_tcp_nodelay, _runtime_dir

logger = logging.getLogger("hx.ipc.ai_bridge")

_IS_WINDOWS = sys.platform.startswith("win")


def _ai_env_name() -> str:
    """解析当前 env.name（与 Engine HMAC 生产判定对齐）."""
    name = env_str("MT_ENV", "").strip()
    if not name:
        name = env_str("ENV_NAME", "").strip()
    try:
        from my_trader_pkg.configs import get_config

        name = (get_config().get_str("env.name", name) or name).strip()
    except Exception:
        logger.debug("env.name 配置读取失败按环境变量兜底: name=%r", name, exc_info=True)
        pass
    return name


def _ai_require_hmac_when_no_secret() -> bool:
    """无密钥时是否仍强制 HMAC（生产恒真；MT_IPC_REQUIRE_HMAC 仅收紧）.

    信任边界专项 (2026-09-15, F-4 单源化): 判定收口到
    ``messages.require_hmac_when_no_secret``(与 engine_server / strategy_server
    共用同一权威源), 本函数保留为薄代理 —— 既有按名 patch 的测试不失效。
    """
    from . import messages

    return messages.require_hmac_when_no_secret(_ai_env_name())


# ──────────────────────────────────────────────────────────────────
# 协议版本与帧常量
# ──────────────────────────────────────────────────────────────────

AI_PROTOCOL_VERSION: int = 1
"""AI Service ↔ HFT Engine IPC 协议版本. 字段变更时递增."""

MIN_AI_PEER_VERSION: int = 1
"""HFT 接受的最旧 AI Service 版本 (含); AI Service 接受的最旧 HFT 版本 (含)."""

# 命令类型
CMD_AI_HELLO: str = "ai_hello"  # AI Service → HFT 握手
CMD_AI_AUTH: str = "ai_auth"  # AI Service → HFT: HMAC 挑战响应 (Phase 2)
CMD_INVOKE_TOOL: str = "invoke_tool"  # AI Service → HFT 工具调用
CMD_HEALTH_CHECK: str = "health_check"  # 双向心跳
CMD_SUBSCRIBE_EVENT: str = "subscribe_event"  # AI Service → HFT 订阅事件推送
CMD_EXECUTE_APPROVED: str = "execute_approved"  # Web → HFT: 执行已人审记录

# 响应类型
EVT_AI_HELLO_ACK: str = "ai_hello_ack"  # HFT → AI Service 握手响应 (可含 challenge)
EVT_AI_AUTH_ACK: str = "ai_auth_ack"  # HFT → AI Service: HMAC 校验通过
EVT_INVOKE_RESULT: str = "invoke_result"  # HFT → AI Service 工具调用结果
EVT_HEALTH_PONG: str = "health_pong"  # 心跳响应
EVT_SUBSCRIBE_ACK: str = "subscribe_ack"  # HFT → AI Service 订阅确认
EVT_EVENT: str = "event"  # HFT → AI Service 事件推送 (无 correlation)
EVT_EXECUTE_RESULT: str = "execute_result"  # HFT → Web: execute_approved 结果
EVT_ERROR: str = "error"  # 任意错误响应

# 慢消费者保护: 单连接单帧推送 drain 上限秒数, 超时丢帧
_EVENT_PUSH_TIMEOUT_S: float = 2.0
# 慢消费者驱逐: 同一连接**连续**推送失败 N 次即断开 (Opus 审计 #1899 ①:
# 超时弃置的 drain 任务会让 OS 写缓冲无界堆积, 卡死的订阅方必须尽早剪掉)
_EVENT_PUSH_MAX_CONSECUTIVE_FAILURES: int = 3
# 同连接 dispatch 并发上限 (E-005): 心跳/快命令不被慢 dispatch 串行阻塞;
# 达上限时主循环等最先完成的 dispatch 再继续读 (背压, 防无界任务堆积)
_MAX_CONCURRENT_DISPATCH_PER_CONNECTION: int = 8


# ──────────────────────────────────────────────────────────────────
# 默认 socket 路径
# ──────────────────────────────────────────────────────────────────


def default_ai_socket_path() -> str:
    """AI Service / HFT Engine 共享的默认 AI socket 路径.

    优先级:
    1. ``MT_AI_SOCKET`` 环境变量(显式指定)
    2. Linux: ``$XDG_RUNTIME_DIR/hx_ai.sock``
    3. Windows: ``tcp:127.0.0.1:19881``
    """
    explicit = env_str("MT_AI_SOCKET", "")
    if explicit:
        return explicit
    if _IS_WINDOWS:
        port = env_int("MT_AI_PORT", 19881)
        return f"tcp:127.0.0.1:{port}"
    # Unix socket 路径恒用 '/' 分隔: os.path.join 在 Windows 上会产出 '\\',
    # 而生产 (Linux) 分支下 _runtime_dir() 返回 POSIX 路径, 拼接语义需平台无关.
    return f"{_runtime_dir()}/hx_ai.sock"


# ──────────────────────────────────────────────────────────────────
# 消息封装
# ──────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class AIMessage:
    """AI IPC 消息载体. NDJSON 一行 = 一条消息.

    字段
    ----
    v : int
        协议版本号 (= AI_PROTOCOL_VERSION). 兼容性判断用.
    type : str
        命令/事件类型, 见模块顶部常量.
    msg_id : str
        消息唯一 id. 请求/响应通过 ``correlation_id`` 关联.
    correlation_id : str | None
        请求的 msg_id (响应消息填); 请求消息为 None.
    ts_ns : int
        发送时刻 ns (UTC).
    source : str
        发送源标签 ("ai" / "human" / "strategy"); 透传到
        ``ToolRegistry.invoke(source=...)``, 用于审计.
    caller_role : str | None
        调用者角色 ("trader" / "admin" / ...), RBAC 用.
    trace_id : str | None
        端到端 trace_id, 贯穿 AI 决策 → 工具 → 订单事件.
    payload : dict
        命令/响应负载 (随 type 而异).
    """

    v: int = AI_PROTOCOL_VERSION
    type: str = ""
    msg_id: str = ""
    correlation_id: str | None = None
    ts_ns: int = 0
    source: str = "ai"
    caller_role: str | None = None
    trace_id: str | None = None
    payload: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> str:
        # audit-review N-1: 注入 _safe_json_default 拦截 Decimal NaN/Inf
        return json.dumps(
            {
                "v": self.v,
                "type": self.type,
                "msg_id": self.msg_id,
                "correlation_id": self.correlation_id,
                "ts_ns": self.ts_ns,
                "source": self.source,
                "caller_role": self.caller_role,
                "trace_id": self.trace_id,
                "payload": self.payload,
            },
            ensure_ascii=False,
            default=_safe_json_default,
            allow_nan=False,
        )

    @classmethod
    def from_json(cls, line: str) -> AIMessage:
        """从 JSON 文本反序列化，带防御性类型校验（minimax-negpath-audit P1 修复）."""
        d = json.loads(line)

        # ── H3-006 (2026-08-16): 根非对象 → 明确拒绝, 不让 AttributeError
        # 打穿客户端读循环 (历史: ``[]`` 一行即可杀死 AI 侧 IPC 通道) ──
        if not isinstance(d, dict):
            raise ValueError(f"AIMessage.from_json: 根必须是 JSON object, got {type(d).__name__}")

        # ── v / ts_ns: int() 转换加 try/except，防止对端发非数字字符串 → ValueError 崩溃 ──
        def _safe_int(key: str, default: int) -> int:
            raw = d.get(key, default)
            try:
                return int(raw)
            except (TypeError, ValueError):
                logger.warning(
                    "AIMessage.from_json: %s=%r 无法转为 int，使用默认值 %d", key, raw, default
                )
                return default

        v = _safe_int("v", AI_PROTOCOL_VERSION)
        ts_ns = _safe_int("ts_ns", 0)

        # ── type: 必填字段，空值拒绝 ──
        raw_type = d.get("type", "")
        msg_type = str(raw_type) if raw_type else ""
        if not msg_type:
            raise ValueError("AIMessage.from_json: 缺少必填字段 'type'")

        # ── payload: 仅 None 时兜底为 {}，不误杀 0 / [] / "" 等合法 falsy 值 ──
        payload_raw = d.get("payload")
        if payload_raw is None:
            payload_raw = {}
        elif not isinstance(payload_raw, dict):
            logger.warning(
                "AIMessage.from_json: payload 不是 dict (type=%s)，兜底为 {}",
                type(payload_raw).__name__,
            )
            payload_raw = {}

        return cls(
            v=v,
            type=msg_type,
            msg_id=str(d.get("msg_id", "")),
            correlation_id=_safe_opt_str(d.get("correlation_id")),
            ts_ns=ts_ns,
            source=str(d.get("source", "ai")),
            caller_role=_safe_opt_str(d.get("caller_role")),
            trace_id=_safe_opt_str(d.get("trace_id")),
            payload=payload_raw,
        )


# ──────────────────────────────────────────────────────────────────
# 帧编解码 (M-16 fix: 长度前缀帧协议)
# ──────────────────────────────────────────────────────────────────

_FRAME_HEADER_SIZE = 4  # 4 字节 big-endian 长度头
_FRAME_MAX_PAYLOAD = 16 * 1024 * 1024  # 16 MiB 上限
# 超过该硬上限的超限帧不做「完整消费」丢弃 (防对端谎报长度导致内存放大), 直接判连接不可信
_FRAME_ABANDON_LIMIT = 64 * 1024 * 1024


class _FrameTooLarge(ValueError):
    """帧长度超限专用异常 (ValueError 子类, 兼容旧异常路径).

    ``drained=True`` 表示超限帧已被完整消费, 帧流保持对齐, 连接可继续复用;
    ``drained=False`` 表示帧未消费 (超 ``_FRAME_ABANDON_LIMIT``), 连接不可信.
    """

    def __init__(self, length: int, *, drained: bool) -> None:
        self.length = length
        self.drained = drained
        super().__init__(f"帧长度超限: {length}")


async def _read_frame(reader: asyncio.StreamReader) -> bytes:
    """读取一帧: 4 字节 big-endian 长度头 + payload (M-16 fix)."""
    header = await reader.readexactly(_FRAME_HEADER_SIZE)
    length = int.from_bytes(header, "big")
    if length > _FRAME_MAX_PAYLOAD:
        # H3-007 (2026-08-16): 服务端出站与客户端入站上限不对称的历史债——
        # 客户端超限帧只报错不断流则帧对齐丢失, 后续全乱; 直接退出读循环则
        # 单帧即可杀通道. 折中: 可容忍范围 (<=64MiB) 完整消费后跳帧继续,
        # 不可容忍范围交给读循环按「连接不可信」退出重连.
        if length <= _FRAME_ABANDON_LIMIT:
            with contextlib.suppress(asyncio.IncompleteReadError):
                await reader.readexactly(length)
        raise _FrameTooLarge(length, drained=length <= _FRAME_ABANDON_LIMIT)
    return await reader.readexactly(length)


def _encode_frame(payload: bytes) -> bytes:
    """编码一帧: 4 字节 big-endian 长度头 + payload (M-16 fix)."""
    return len(payload).to_bytes(_FRAME_HEADER_SIZE, "big") + payload


def _new_msg_id() -> str:
    return uuid.uuid4().hex


def _wall_ns() -> int:
    # 与 ``python/clock.py`` 的 ``clock.wall_ns()`` 同源, 但避免环依赖
    return int(time.time_ns())


def _safe_opt_str(raw: Any) -> str | None:
    """可选字符串字段归一化 (H3-006): 非 None 一律转 str, 防列表/dict 值
    进入 ``correlation_id`` 等字段导致读循环 TypeError."""
    return str(raw) if raw is not None else None


def _parse_tcp_endpoint(socket_path: str) -> tuple[str, int]:
    """解析 ``tcp:HOST:PORT`` / ``tcp:[HOST]:PORT`` (H3-015: 支持 IPv6 括号写法).

    E-006 (2026-08-16): 缺 host (``tcp:19881``) 显式拒绝 —— host 为空串时
    asyncio 会绑定**所有**网络接口, 端口暴露面意外扩大 (peer_auth 回环校验
    只是握手层兜底, 绑定面本身就该收敛; 全接口需显式 ``tcp:0.0.0.0:PORT``).
    """
    rest = socket_path[len("tcp:") :]
    host, _, port_s = rest.rpartition(":")
    if not host:
        raise ValueError(f"tcp endpoint 缺少 host (空 host 会绑定所有接口): {socket_path!r}")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    return host, int(port_s)


def _unlink_stale_socket_file(path: str) -> None:
    """UDS start() 前清理残留 socket 文件 (H3-012, 2026-08-16).

    仅删除真正的 unix socket 文件; 路径被误配为普通文件/目录时拒绝并抛
    ``RuntimeError``, 绝不静默删除任意文件 (历史: ``os.path.exists → unlink``
    会无条件删除 ``MT_AI_SOCKET`` 指向的任何既有文件).
    """
    import stat as stat_mod

    try:
        st = os.stat(path)
    except FileNotFoundError:
        return
    if not stat_mod.S_ISSOCK(st.st_mode):
        raise RuntimeError(f"AI socket 路径已存在且不是 unix socket, 拒绝删除: {path}")
    try:
        os.unlink(path)
    except OSError as e:
        logger.warning("AIIPCServer: 清理旧 socket %s 失败: %s", path, e)


# ──────────────────────────────────────────────────────────────────
# Server (运行在 HFT Engine 进程内)
# ──────────────────────────────────────────────────────────────────


# 工具调用 dispatcher 签名
# (tool_name, args, source, caller_role) -> awaitable[dict]
ToolDispatcher = Callable[..., Any]


class AIIPCServer:
    """HFT 端 AI IPC Server. 接受多个 AI Service 连接.

    生命周期
    --------
    1. ``__init__`` 注入 ``tool_dispatcher`` (通常 = ``get_tool_registry().invoke``)
    2. ``start()`` —— 启动 asyncio Server (UDS 或 TCP)
    3. 客户端连接 → 自动握手 → 进入消息处理循环
    4. 收到 ``invoke_tool`` → 调用 dispatcher → 回 ``invoke_result``
    5. ``stop()`` —— 优雅关闭

    线程模型
    --------
    Server 跑在 BridgeActor 同一 asyncio 事件循环中. 工具 dispatch 默认是
    异步的, **不阻塞** 事件循环. 长耗时工具应自行 ``loop.run_in_executor``.
    """

    def __init__(
        self,
        *,
        socket_path: str | None = None,
        tool_dispatcher: ToolDispatcher | None = None,
        approval_gate: Any | None = None,
        invoke_source_allowlist: set[str] | frozenset[str] | None = None,
        invoke_caller_role_allowlist: set[str] | frozenset[str] | None = None,
        max_connections: int | None = None,
        idle_timeout_seconds: float | None = None,
        # F-01/XA-005: execute_approved 通道独立密钥 (MT_IPC_EXEC_SECRET,
        # 仅 Web Monitor 进程持有); None = 回退连接钉死校验 (开发口径)
        execute_approved_secret: str | None = None,
    ) -> None:
        """
        Parameters
        ----------
        socket_path : str, optional
            socket 路径; ``None`` 使用 :func:`default_ai_socket_path`.
            ``"tcp:HOST:PORT"`` 形式启用 TCP 模式.
        tool_dispatcher : ToolDispatcher, optional
            工具调用分发函数 (``CMD_INVOKE_TOOL``), 签名:
            ``async def dispatch(tool_name, *, source, caller_role, **args) -> dict``.
            ``None`` 时回退到 ``ai_tools.registry.get_tool_registry().invoke``.
        approval_gate : ApprovalGate, optional
            仅供 ``CMD_EXECUTE_APPROVED``: 对**已人审**记录做
            ``execute_approved`` (HFT 真 ToolRegistry). ``None`` 时该命令
            fail-closed. **不**提供 IPC 批准入口 — 批准权在 Web JWT.
        invoke_source_allowlist : set[str] | frozenset[str], optional
            ``CMD_INVOKE_TOOL`` 等动作命令的自报 source 白名单 (H3-001).
        invoke_caller_role_allowlist : set[str] | frozenset[str], optional
            自报 caller_role 白名单 (H3-001).
        max_connections : int, optional
            连接数上限 (H3-014); ``None`` 不限.
        idle_timeout_seconds : float, optional
            认证后静默连接 idle 超时秒 (H3-014); ``None``/<=0 不限.
        execute_approved_secret : str, optional
            execute_approved 通道独立 HMAC 密钥 (F-01/XA-005).

        Notes
        -----
        历史参数 ``agent_dispatcher`` / ``credential_reloader`` /
        ``health_extras_provider`` 服务于 AI Service 进程内的 Agent 触发
        server (19882), 该装配已随 DSH 迁移 (#3571) 删除, 死参数随之移除.
        """
        self._socket_path = socket_path or default_ai_socket_path()
        self._dispatcher = tool_dispatcher
        self._approval_gate = approval_gate
        # H3-001 (2026-08-16): invoke_tool 身份白名单 —— source/caller_role 是
        # 客户端自报字段, 服务端按白名单 fail-closed 校验, 封死 admin 伪造
        # (None = 不校验, 兼容测试/非生产装配; 生产装配见 run_hft_engine).
        self._invoke_source_allowlist: set[str] | frozenset[str] | None = invoke_source_allowlist
        self._invoke_caller_role_allowlist: set[str] | frozenset[str] | None = (
            invoke_caller_role_allowlist
        )
        # H3-014 (2026-08-16): 连接数上限 (None = 不限)
        self._max_connections = max_connections
        # H3-014 (2026-08-16): 认证后静默连接的 idle 超时 (秒; None/<=0 = 不限).
        # 覆盖所有帧读取 (含 dispatch 在途的前瞻读), 与断连同语义: 取消在途并收尾
        self._idle_timeout_seconds = idle_timeout_seconds
        self._server: asyncio.AbstractServer | None = None
        self._connections: set[asyncio.StreamWriter] = set()
        self._stopped = asyncio.Event()
        self._started = False
        # 事件订阅: writer → 订阅 topic 集合 ("*" = 全部). 连接断开即清理.
        self._subscriptions: dict[asyncio.StreamWriter, set[str]] = {}
        # XA-005 (2026-08-16): 连接级身份钉死 —— writer → 握手 hello 帧声明的
        # source. execute_approved 等身份敏感命令只采信钉死值, 不再单独信任
        # 帧内自报字段 (防共享 secret 下被攻陷进程伪造 human 时点劫持).
        self._pinned_sources: dict[asyncio.StreamWriter, str | None] = {}
        # F-01/XA-005 (2026-08-16): execute 通道独立密钥 (盲审闭环层)
        self._exec_secret = execute_approved_secret or None
        self._event_seq = 0
        self._events_dropped = 0
        # writer → 连续推送失败次数 (成功清零; 达上限驱逐连接)
        self._push_failures: dict[asyncio.StreamWriter, int] = {}
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def socket_path(self) -> str:
        return self._socket_path

    @property
    def is_running(self) -> bool:
        """server 是否处于运行态 (D-013, 2026-08-16: 入站 server 存活观测).

        start 前与 stop 后均为 False; 供 AI Service 心跳 extras / 健康探活
        读取 —— 此前观测只覆盖出站 HFT 连接, agent server 静默死亡无人知.

        D-018 (2026-08-16 独立审计): 仅凭 ``_started``/``_stopped`` 无法反映
        serve 层静默死亡 —— 底层 asyncio Server 关闭 (accept 循环退出) 后仍会
        报 True. 运行态还要求底层 Server 仍在 serving.
        """
        if not (self._started and not self._stopped.is_set()):
            return False
        server = self._server
        return server is not None and server.is_serving()

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    @property
    def subscriber_count(self) -> int:
        return len(self._subscriptions)

    @property
    def events_dropped(self) -> int:
        """因慢消费者背压被丢弃的事件帧累计 (运维观测用)."""
        return self._events_dropped

    async def start(self) -> None:
        """启动 server (幂等)."""
        if self._started:
            return
        # 重启修复 (2026-08-08): stop() 会 set ``_stopped``；若不在重新启动时
        # 复位，stop→start 后 ``_handle_client`` 的 ``while not self._stopped.is_set()``
        # 条件恒假，新连接握手成功即被丢进 finally 丢弃，且 ``serve_forever``
        # 立即返回 —— server 看似存活 (socket 已绑定、_started=True) 实则不处理
        # 任何消息。启动前必须清除停止标记。
        self._stopped.clear()
        self._loop = asyncio.get_running_loop()
        if self._socket_path.startswith("tcp:"):
            host, port = _parse_tcp_endpoint(self._socket_path)
            self._server = await asyncio.start_server(self._handle_client, host=host, port=port)
            logger.info("AIIPCServer 启动 (TCP %s:%d)", host, port)
        else:
            # BUG-009 修复: UDS start() 前确保 socket 父目录存在
            _socket_dir = os.path.dirname(self._socket_path)
            if _socket_dir:
                os.makedirs(_socket_dir, mode=0o700, exist_ok=True)
            # UDS: 清理可能残留的 socket 文件 (H3-012: 仅 socket 文件可删)
            _unlink_stale_socket_file(self._socket_path)
            old_umask = os.umask(0o177)
            try:
                # Python 3.11+ 移除 asyncio.start_unix_server；loop.create_unix_server
                # 需要 protocol factory —— 用 StreamReaderProtocol(client_connected_cb)
                # 等价迁移回调式流服务器。
                self._server = await self._loop.create_unix_server(
                    lambda: asyncio.StreamReaderProtocol(
                        asyncio.StreamReader(), self._handle_client
                    ),
                    path=self._socket_path,
                )
            finally:
                os.umask(old_umask)
            logger.info("AIIPCServer 启动 (UDS %s)", self._socket_path)
        self._started = True

    async def stop(self) -> None:
        """优雅停机."""
        if not self._started:
            return
        self._stopped.set()
        for w in list(self._connections):
            with contextlib.suppress(Exception):
                w.close()
        # H3-011 (2026-08-16): 同步清空订阅/失败计数表 —— 旧实现依赖各
        # _handle_client 的 finally 异步收尾, stop→start 后残留死 writer 条目
        # 会被 publish_event 误计 delivered、subscriber_count 虚高.
        # E-010 (2026-08-16): 连接表同步清空 —— H3-011 漏了第三张表, stop→start
        # 窗口 connection_count 虚高. (_event_seq 有意不复位: seq 仅信息性字段,
        # 重启回退无害, 保持单调更保守.)
        remaining = len(self._connections)
        self._subscriptions.clear()
        self._push_failures.clear()
        self._connections.clear()
        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
        self._server = None
        self._started = False
        logger.info("AIIPCServer 已停止 (active_connections=%d)", remaining)

    async def serve_forever(self) -> None:
        """阻塞直到 ``stop()`` 被调用."""
        if not self._started:
            await self.start()
        await self._stopped.wait()

    async def _read_frame_with_idle(self, reader: asyncio.StreamReader) -> bytes:
        """读一帧; 配置了 idle 超时则静默连接超时即断 (H3-014).

        超时抛 ``TimeoutError``, 与断连 (IncompleteReadError/ConnectionResetError)
        同语义: 取消在途 dispatch 并收尾连接.
        """
        idle = self._idle_timeout_seconds
        if idle is None or idle <= 0:
            return await _read_frame(reader)
        return await asyncio.wait_for(_read_frame(reader), timeout=idle)

    async def _read_next_frame(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bytes:
        """读下一业务帧; 可容忍超限帧 (16-64MiB, 已完整消费) 回错误帧并继续.

        E-004b (2026-08-16): 与客户端读循环的超限双档 (H3-007) 对称 —— 服务端
        此前对入站超限帧直接让 ``_FrameTooLarge`` 落进外层 ``except Exception``
        粗断连, 单帧即杀通道 (大请求帧 = 通道断 + 重连重试 = 断连循环).
        不可容忍档 (超 64MiB 未消费, 帧流失对齐) 仍上抛断连.
        """
        while True:
            try:
                return await self._read_frame_with_idle(reader)
            except _FrameTooLarge as e:
                if not e.drained:
                    raise
                logger.warning("AIIPCServer: 收到超限帧 %d bytes (已跳过), 连接继续", e.length)
                await self._send_error(
                    writer, correlation_id=None, error=f"frame_too_large: {e.length} bytes 超上限"
                )

    # ── 连接处理 ─────────────────────────────────────────────────

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        peer = writer.get_extra_info("peername") or "unix"
        _enable_tcp_nodelay(writer)
        # P0-01 (2026-06-10): 对等身份验证 —— 使用共享模块 ipc/peer_auth.
        # 严格的 HMAC 挑战-响应认证将在 Phase 2 跟进.
        from my_trader_pkg.ipc.peer_auth import check_peer_cred as _check_peer

        if not _check_peer(writer):
            logger.critical("AIIPCServer: 对等身份验证失败 %s, 拒绝连接", peer)
            writer.close()
            with contextlib.suppress(TimeoutError, Exception):
                await asyncio.wait_for(writer.wait_closed(), timeout=2.0)
            return
        if self._max_connections is not None and len(self._connections) >= self._max_connections:
            # H3-014 (2026-08-16): 连接数上限, 超限即拒 (本机资源耗尽防线)
            logger.warning("AIIPCServer: 连接数达上限 %d, 拒绝 %s", self._max_connections, peer)
            writer.close()
            with contextlib.suppress(TimeoutError, Exception):
                await asyncio.wait_for(writer.wait_closed(), timeout=2.0)
            return
        self._connections.add(writer)
        logger.info("AIIPCServer: 客户端连接 %s (total=%d)", peer, len(self._connections))

        try:
            handshake_ok = await self._handshake(reader, writer)
            if not handshake_ok:
                logger.warning("AIIPCServer: 客户端 %s 握手失败, 关闭连接", peer)
                return

            # M-16 fix: 改用长度前缀帧协议读取
            raw = await self._read_next_frame(reader, writer)
            # E-005 (2026-08-16): 同连接 dispatch 有界并发 —— 旧实现 `await dispatch_task`
            # 把同连接所有命令串行化 (心跳被在途慢 dispatch 阻塞至超时误报死亡, 与客户端
            # 「支持并发 in-flight 调用」契约不符); 改为在途任务集: 断连/idle 全取消
            # (保留 H3-003 语义), 达并发上限时等最先完成的一个做背压 (防无界任务堆积)。
            inflight: set[asyncio.Task[None]] = set()

            def _reap_dispatch(t: asyncio.Task[None]) -> None:
                inflight.discard(t)
                if not t.cancelled():
                    exc = t.exception()
                    if exc is not None:
                        logger.error("AIIPCServer: dispatch 任务异常 (peer=%s): %r", peer, exc)

            while not self._stopped.is_set():
                try:
                    msg = AIMessage.from_json(raw.decode("utf-8", errors="replace"))
                except Exception as e:
                    await self._send_error(writer, correlation_id=None, error=f"invalid_json: {e}")
                    raw = await self._read_next_frame(reader, writer)
                    continue
                dispatch_task = asyncio.create_task(self._dispatch(msg, writer))
                inflight.add(dispatch_task)
                dispatch_task.add_done_callback(_reap_dispatch)
                # 背压: 在途 dispatch 达上限时等最先完成的一个
                while len(inflight) >= _MAX_CONCURRENT_DISPATCH_PER_CONNECTION:
                    await asyncio.wait(inflight, return_when=asyncio.FIRST_COMPLETED)
                try:
                    # 前瞻读下一帧: dispatch 进行中客户端断连 (EOF/RST) 时
                    # 立即取消全部在途调用, 不再空跑 (H3-003, 2026-08-16);
                    # idle 超时 (H3-014) 同样取消在途并收尾
                    raw = await self._read_next_frame(reader, writer)
                except (asyncio.IncompleteReadError, ConnectionResetError, TimeoutError):
                    for t in inflight:
                        t.cancel()
                    with contextlib.suppress(Exception):
                        await asyncio.gather(*inflight, return_exceptions=True)
                    raise
        except (asyncio.IncompleteReadError, ConnectionResetError, TimeoutError):
            logger.debug("AI IPC 客户端读帧失败按断连收尾: peer=%r", peer, exc_info=True)
            pass
        except Exception:
            logger.exception("AIIPCServer: 客户端 %s 处理异常", peer)
        finally:
            self._connections.discard(writer)
            self._subscriptions.pop(writer, None)
            self._pinned_sources.pop(writer, None)
            self._push_failures.pop(writer, None)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                logger.debug("AI writer 关闭失败按忽略继续: peer=%r", peer, exc_info=True)
                pass
            logger.info("AIIPCServer: 客户端 %s 断开 (remaining=%d)", peer, len(self._connections))

    async def _handshake(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        """hello 版本协商 + 可选 HMAC 挑战-响应 (Phase 2, 对齐 Engine↔Web).

        流程
        ----
        1. Client ``ai_hello`` → Server 校验协议版本
        2. Server ``ai_hello_ack`` 携带 ``challenge`` / ``hmac_required``
        3. 若需 HMAC: Client ``ai_auth{hmac_response}`` → Server 校验 → ``ai_auth_ack``
           生产无密钥 fail-closed; dev 无密钥可跳过第二轮
        """
        try:
            raw = await asyncio.wait_for(_read_frame(reader), timeout=10.0)
        except TimeoutError:
            await self._send_error(writer, correlation_id=None, error="handshake_timeout")
            return False
        try:
            hello = AIMessage.from_json(raw.decode("utf-8", errors="replace"))
        except Exception as e:
            await self._send_error(writer, correlation_id=None, error=f"hello_invalid: {e}")
            return False
        if hello.type != CMD_AI_HELLO:
            await self._send_error(
                writer, correlation_id=hello.msg_id, error=f"expected_hello, got {hello.type!r}"
            )
            return False
        # H3-015c (2026-08-16): 对端自报版本号非整数时回 error 帧并拒绝,
        # 不得让 ValueError 打穿 _handshake 造成「无 error 帧的粗断连」
        try:
            peer_ver = int(hello.payload.get("protocol_version", 0))
        except (TypeError, ValueError):
            await self._send_error(
                writer,
                correlation_id=hello.msg_id,
                error=f"protocol_version_invalid: {hello.payload.get('protocol_version')!r}",
            )
            return False
        if peer_ver < MIN_AI_PEER_VERSION or peer_ver > AI_PROTOCOL_VERSION:
            await self._send_error(
                writer,
                correlation_id=hello.msg_id,
                error=(
                    f"protocol_version_mismatch: peer={peer_ver} "
                    f"server={AI_PROTOCOL_VERSION} min={MIN_AI_PEER_VERSION}"
                ),
            )
            return False

        # XA-005 (2026-08-16): 握手即把连接级 source 钉死 (hello 帧自带,
        # 客户端构造时固定的身份声明). execute_approved 等身份敏感命令
        # 只采信钉死值 —— 帧内 source 是可伪造的自报字段, 共享 secret 下
        # 被攻陷进程无法借自己的连接冒充 human 触发已批准记录执行.
        self._pinned_sources[writer] = str(hello.source or "")

        try:
            from my_trader_pkg.ipc.messages import (
                compute_ipc_hmac,
                generate_challenge,
                get_ipc_secret,
            )
        except ImportError:
            from .messages import (
                compute_ipc_hmac,
                generate_challenge,
                get_ipc_secret,
            )

        ipc_secret = get_ipc_secret() or ""
        require = bool(ipc_secret) or _ai_require_hmac_when_no_secret()
        challenge = generate_challenge() if require else ""

        ack = AIMessage(
            type=EVT_AI_HELLO_ACK,
            msg_id=_new_msg_id(),
            correlation_id=hello.msg_id,
            ts_ns=_wall_ns(),
            source="hft",
            payload={
                "protocol_version": AI_PROTOCOL_VERSION,
                "min_peer_version": MIN_AI_PEER_VERSION,
                "server": "hft_engine",
                "challenge": challenge,
                "hmac_required": require,
            },
        )
        await self._send(writer, ack)

        if not require:
            logger.info("AIIPCServer: 握手成功 peer_version=%d (HMAC 跳过)", peer_ver)
            return True

        if not ipc_secret:
            await self._send_error(
                writer,
                correlation_id=hello.msg_id,
                error="production_requires_ipc_secret: set MT_IPC_SECRET or .ipc_secret",
            )
            logger.error("AIIPCServer: 生产/强制 HMAC 但无 IPC 密钥, 拒绝握手")
            return False

        try:
            auth_raw = await asyncio.wait_for(_read_frame(reader), timeout=10.0)
            auth = AIMessage.from_json(auth_raw.decode("utf-8", errors="replace"))
        except TimeoutError:
            await self._send_error(writer, correlation_id=None, error="auth_timeout")
            return False
        except Exception as e:
            await self._send_error(writer, correlation_id=None, error=f"auth_invalid: {e}")
            return False
        if auth.type != CMD_AI_AUTH:
            await self._send_error(
                writer,
                correlation_id=auth.msg_id,
                error=f"expected_ai_auth, got {auth.type!r}",
            )
            return False
        hmac_response = auth.payload.get("hmac_response", "")
        if not isinstance(hmac_response, str) or not hmac_response:
            await self._send_error(
                writer, correlation_id=auth.msg_id, error="missing_hmac_response"
            )
            return False
        expected = compute_ipc_hmac(ipc_secret, challenge)
        if not hmac_mod.compare_digest(hmac_response, expected):
            await self._send_error(
                writer, correlation_id=auth.msg_id, error="hmac_response_mismatch"
            )
            logger.warning("AIIPCServer: HMAC 认证失败")
            return False

        auth_ack = AIMessage(
            type=EVT_AI_AUTH_ACK,
            msg_id=_new_msg_id(),
            correlation_id=auth.msg_id,
            ts_ns=_wall_ns(),
            source="hft",
            payload={"ok": True},
        )
        await self._send(writer, auth_ack)
        logger.info("AIIPCServer: 握手成功 peer_version=%d (HMAC 通过)", peer_ver)
        return True

    async def _dispatch(self, msg: AIMessage, writer: asyncio.StreamWriter) -> None:
        """分发已解码的消息."""
        if msg.type == CMD_HEALTH_CHECK:
            payload: dict[str, Any] = {}
            # 保留键最后写入
            payload["alive"] = True
            payload["server_ts_ns"] = _wall_ns()
            pong = AIMessage(
                type=EVT_HEALTH_PONG,
                msg_id=_new_msg_id(),
                correlation_id=msg.msg_id,
                ts_ns=_wall_ns(),
                source="hft",
                payload=payload,
            )
            await self._send(writer, pong)
            return

        if msg.type == CMD_INVOKE_TOOL:
            tool_name = str(msg.payload.get("tool", ""))
            args = msg.payload.get("args") or {}
            if not isinstance(args, dict):
                await self._send_invoke_result(
                    writer, msg.msg_id, {"success": False, "error": "args_must_be_object"}
                )
                return
            result = await self._invoke_tool(
                tool_name=tool_name,
                args=args,
                source=msg.source,
                caller_role=msg.caller_role,
                trace_id=msg.trace_id,
            )
            await self._send_invoke_result(writer, msg.msg_id, result)
            return

        if msg.type == CMD_EXECUTE_APPROVED:
            # XA-005 (2026-08-16): 优先采信握手钉死的连接级 source —— 帧内
            # 自报字段可伪造, 钉死值在共享 secret 威胁模型下才是本连接的
            # 真实身份 (Web 侧 human 客户端 / AI Service "ai" 客户端).
            pinned_source = self._pinned_sources.get(writer)
            if pinned_source is not None and pinned_source != "human":
                logger.warning(
                    "AIIPCServer: execute_approved 拒绝非 human 连接 id=%s "
                    "pinned_source=%r msg_source=%r",
                    msg.payload.get("approval_id"),
                    pinned_source,
                    msg.source,
                )
                await self._send_execute_result(
                    writer,
                    msg.msg_id,
                    {
                        "success": False,
                        "error": (
                            "source_not_allowed: execute_approved 仅限 human "
                            f"来源连接 (握手钉死 source={pinned_source!r})"
                        ),
                    },
                )
                return
            # F-01/XA-005 加固 (2026-08-16): 配置 execute 通道独立密钥时,
            # 帧必须携带以该密钥对 approval_id 计算的 HMAC —— 只有持密钥的
            # Web Monitor 能构造; 被攻陷的 AI Service 进程 (握有共享
            # .ipc_secret 但不含 MT_IPC_EXEC_SECRET) 即使新开连接自报
            # source="human" 也过不了本层 (盲审 F-01 闭环).
            if self._exec_secret:
                from my_trader_pkg.ipc.messages import compute_ipc_hmac

                approval_id_for_hmac = str(msg.payload.get("approval_id") or "")
                provided = str(msg.payload.get("exec_hmac") or "")
                expected = compute_ipc_hmac(self._exec_secret, approval_id_for_hmac)
                if not provided or not hmac_mod.compare_digest(provided, expected):
                    logger.warning(
                        "AIIPCServer: execute_approved 拒绝无有效 exec_hmac "
                        "id=%s (execute 通道独立密钥已配置)",
                        approval_id_for_hmac,
                    )
                    await self._send_execute_result(
                        writer,
                        msg.msg_id,
                        {
                            "success": False,
                            "error": (
                                "exec_auth_invalid: execute_approved 需要以 "
                                "MT_IPC_EXEC_SECRET 计算的 exec_hmac"
                            ),
                        },
                    )
                    return
            result = await self._execute_approved(msg)
            await self._send_execute_result(writer, msg.msg_id, result)
            return

        if msg.type == CMD_SUBSCRIBE_EVENT:
            topics_raw = msg.payload.get("topics") or []
            if not isinstance(topics_raw, list):
                await self._send_error(
                    writer, correlation_id=msg.msg_id, error="topics_must_be_array"
                )
                return
            topics = {str(t).strip() for t in topics_raw if str(t).strip()}
            if not topics:
                topics = {"*"}  # 空 = 订阅全部
            self._subscriptions[writer] = topics
            ack = AIMessage(
                type=EVT_SUBSCRIBE_ACK,
                msg_id=_new_msg_id(),
                correlation_id=msg.msg_id,
                ts_ns=_wall_ns(),
                source="hft",
                payload={"topics": sorted(topics), "subscribers": len(self._subscriptions)},
            )
            await self._send(writer, ack)
            logger.info(
                "AIIPCServer: 订阅事件 topics=%s (subscribers=%d)",
                sorted(topics),
                len(self._subscriptions),
            )
            return

        await self._send_error(
            writer, correlation_id=msg.msg_id, error=f"unknown_type: {msg.type!r}"
        )

    # ── 事件发布 (HFT 域调用) ────────────────────────────────────

    async def publish_event(
        self,
        topic: str,
        data: dict[str, Any],
        *,
        trace_id: str | None = None,
    ) -> int:
        """向所有匹配订阅的连接推送一条事件, 返回成功投递的连接数.

        语义
        ----
        - fire-and-forget: 不等 ack、不重放; 断线/慢消费者的帧直接丢
          (``events_dropped`` 计数), **绝不阻塞发布方**超过
          ``_EVENT_PUSH_TIMEOUT_S`` (全部匹配订阅方并发共享同一预算,
          H3-005: 慢订阅方不再顺延健康订阅方的同帧送达).
        - 慢消费者驱逐: 同一连接连续失败 ``_EVENT_PUSH_MAX_CONSECUTIVE_FAILURES``
          次即断开 (防超时弃置的写任务在 OS 缓冲无界堆积).
        - L2 监管红线纵深防御: topic 命中 L2 raw 类型直接拒发 (上游
          engine_server 已拦, 这里再守一道 — 与 kafka_tap 同款 defensive).
        - 无订阅者时零开销直接返回 0 (HFT 侧可无条件调用).
        """
        if not self._subscriptions:
            return 0
        try:
            from my_trader_pkg.ipc.constants import L2_RESTRICTED_EVENT_TYPES
        except ImportError:  # 相对导入环境 (罕见)
            from .constants import L2_RESTRICTED_EVENT_TYPES
        if str(topic) in L2_RESTRICTED_EVENT_TYPES:
            logger.warning("AIIPCServer: L2 raw 事件被 defensive 拦截, 拒绝推送 (topic=%s)", topic)
            return 0
        self._event_seq += 1
        evt = AIMessage(
            type=EVT_EVENT,
            msg_id=_new_msg_id(),
            correlation_id=None,
            ts_ns=_wall_ns(),
            source="hft",
            trace_id=trace_id,
            payload={"topic": str(topic), "seq": self._event_seq, "data": data},
        )
        targets = [
            w
            for w, topics in list(self._subscriptions.items())
            if "*" in topics or str(topic) in topics
        ]
        if not targets:
            return 0

        async def _push_one(w: asyncio.StreamWriter) -> tuple[asyncio.StreamWriter, bool]:
            try:
                await asyncio.wait_for(self._send(w, evt), timeout=_EVENT_PUSH_TIMEOUT_S)
                return w, True
            except Exception:
                return w, False

        # H3-005 (2026-08-16): 并发 fan-out —— 旧串行逐个 drain 时, 一个卡死的
        # 订阅方把排在它之后的健康订阅方同帧送达顺延 2s×k; 并发后全体共享
        # 同一个 2s 预算, 驱逐 (H3-004 起含死连接) 语义不变.
        results = await asyncio.gather(*(_push_one(w) for w in targets))
        delivered = 0
        for w, ok in results:
            if ok:
                delivered += 1
                self._push_failures.pop(w, None)
                continue
            self._events_dropped += 1
            fails = self._push_failures.get(w, 0) + 1
            self._push_failures[w] = fails
            logger.warning(
                "AIIPCServer: 事件推送失败/背压 topic=%s seq=%d (dropped=%d, 该连接连续失败 %d/%d)",
                topic,
                self._event_seq,
                self._events_dropped,
                fails,
                _EVENT_PUSH_MAX_CONSECUTIVE_FAILURES,
            )
            if fails >= _EVENT_PUSH_MAX_CONSECUTIVE_FAILURES:
                self._evict_slow_subscriber(w)
        return delivered

    def _evict_slow_subscriber(self, writer: asyncio.StreamWriter) -> None:
        """驱逐连续背压的订阅连接: 摘订阅表 + 关 socket (读循环随之收尾清理)."""
        self._subscriptions.pop(writer, None)
        self._push_failures.pop(writer, None)
        logger.warning(
            "AIIPCServer: 慢消费者连续背压达上限, 驱逐连接 (remaining_subscribers=%d)",
            len(self._subscriptions),
        )
        with contextlib.suppress(Exception):
            writer.close()

    def publish_event_threadsafe(
        self,
        topic: str,
        data: dict[str, Any],
        *,
        trace_id: str | None = None,
    ) -> None:
        """非 asyncio 线程 (NT MessageBus 回调等) 的发布入口.

        把 ``publish_event`` 调度到 server 的事件循环, 不等待结果 (fire-and-forget).
        server 未启动时静默丢弃.
        """
        loop = self._loop
        if loop is None or loop.is_closed() or not self._subscriptions:
            return
        asyncio.run_coroutine_threadsafe(self.publish_event(topic, data, trace_id=trace_id), loop)

    async def _execute_approved(self, msg: AIMessage) -> dict[str, Any]:
        """执行**已人审**的审批记录 (Web JWT 批准后 IPC 转发到本 HFT gate).

        安全契约
        --------
        - 本命令**不**做 approve/reject; 状态须已是 ``approved`` (共享 SQLite).
        - 未注入 ``approval_gate`` → fail-closed.
        - ``claim_for_execution`` CAS: 并发 Web/IPC 只会有一个赢家真实下单.
        - pending / 终态 → ``unexpected_status``, 绝不 invoke.
        """
        gate = self._approval_gate
        if gate is None:
            return {
                "success": False,
                "error": (
                    "approval_gate_unavailable: 本 AIIPCServer 未注入 approval_gate "
                    "(仅 HFT 生产装配注入)"
                ),
            }
        approval_id = str(msg.payload.get("approval_id") or "").strip()
        if not approval_id:
            return {"success": False, "error": "approval_id_required"}
        # H3-002 (2026-08-16): 执行已批准记录仅限 human 来源 —— AI Service 与 Web
        # 共用同一 MT_AI_SOCKET, 服务端必须按 source 门控, 否则被攻陷的 AI 进程
        # 可对「已批准未执行」的记录随时触发真执行 (时点劫持).
        if msg.source != "human":
            logger.warning(
                "AIIPCServer: execute_approved 拒绝非 human 来源 id=%s source=%r caller_role=%r",
                approval_id,
                msg.source,
                msg.caller_role,
            )
            return {
                "success": False,
                "error": (
                    f"source_not_allowed: execute_approved 仅限 human 来源, got {msg.source!r}"
                ),
            }
        # H3-009 (2026-08-16): 执行者身份 (trace_id/caller_role) 落审计日志,
        # 补 HFT 执行链的身份断链 (gate 接口本身不收执行者参数)
        logger.info(
            "AIIPCServer: execute_approved id=%s source=%s caller_role=%s trace_id=%s",
            approval_id,
            msg.source,
            msg.caller_role,
            msg.trace_id,
        )
        try:
            # K-001 (2026-08-16): msg.trace_id 只落日志不够 —— 注入 ContextVar,
            # gate.execute_approved → registry.invoke 的审计记录才能按原 trace 归因
            with use_trace_id(msg.trace_id) if msg.trace_id else contextlib.nullcontext():
                result = await gate.execute_approved(approval_id)
            if not isinstance(result, dict):
                return {
                    "success": False,
                    "error": f"execute_approved_returned_non_dict: {type(result).__name__}",
                }
            return result
        except Exception as e:
            logger.exception("AIIPCServer: execute_approved id=%s 异常", approval_id)
            return {"success": False, "error": str(e)}

    def _identity_denied(self, source: str, caller_role: str | None) -> dict[str, Any] | None:
        """H3-001/D-001 (2026-08-16): 自报身份按服务端白名单 fail-closed 校验.

        source/caller_role 是客户端自报字段, 不校验即允许伪造 admin 绕过工具层
        RBAC. 适用于动作类命令 (invoke_tool); ``None`` (未配置白名单, 兼容
        测试/非生产装配) 不校验. 命中返回错误 dict, 未命中返回 None.
        """
        if (
            self._invoke_source_allowlist is not None
            and source not in self._invoke_source_allowlist
        ):
            return {
                "success": False,
                "error": f"identity_denied: source {source!r} 不在服务端白名单",
            }
        if (
            self._invoke_caller_role_allowlist is not None
            and caller_role not in self._invoke_caller_role_allowlist
        ):
            return {
                "success": False,
                "error": f"identity_denied: caller_role {caller_role!r} 不在服务端白名单",
            }
        return None

    async def _invoke_tool(
        self,
        *,
        tool_name: str,
        args: dict[str, Any],
        source: str,
        caller_role: str | None,
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """通过 dispatcher 调用工具, 默认走 ToolRegistry.

        K-001 (2026-08-16): ``trace_id`` 注入 ContextVar —— dispatcher 链内的
        ApprovalGate / ToolRegistry 审计记录经 ``tracing.get_trace_id_or`` 兜底
        捡到归因, ai_decision.jsonl 不再出现无 trace 的工具调用.
        """
        dispatcher = self._dispatcher
        if dispatcher is None:
            # 延迟 import 避免循环
            from my_trader_pkg.ai_tools.registry import get_tool_registry

            registry = get_tool_registry()
            # C-A1 修复 (audit 2026-05-29): 未注入经 ApprovalGate 的 dispatcher 时,
            # 默认 ToolRegistry.invoke 只校验 rbac_scope/rate_limit, 不读
            # require_confirmation、不路由 ApprovalGate. 对需人工审批的写工具
            # (submit_order 等) fail-closed 拒绝, 杜绝 "AIIPCServer 一旦在生产
            # 实例化(默认 dispatcher)即绕过审批直达真实下单" 的暗雷. 生产装配
            # (run_hft_engine.setup_ai_ipc_server) 已注入
            # ApprovalGate.invoke_with_approval, 本分支是注入缺失时的兜底防线
            # (H3-010, 2026-08-16: 校正「未在生产入口实例化」的过期注释).
            schema = registry.get_schema(tool_name)
            if schema is not None and getattr(schema, "require_confirmation", False):
                logger.critical(
                    "AIIPCServer: 工具 %s 需人工审批但未注入经 ApprovalGate 的 "
                    "dispatcher, fail-closed 拒绝 (C-A1 安全门控)",
                    tool_name,
                )
                return {
                    "success": False,
                    "error": (
                        f"工具 {tool_name} 需人工审批, 但 AIIPCServer 未注入经 "
                        f"ApprovalGate 的 dispatcher — fail-closed 拒绝 (C-A1)"
                    ),
                }
            # XA-004 (2026-08-16): 未注入 dispatcher 即本进程没有审批链 ——
            # 回退分支只放行纯只读工具. side_effect != "read" 的写/破坏性
            # 工具 (队列写/状态翻转等) 在此回退链会被本地真实执行且无人审,
            # 故一律 fail-closed 拒绝 (原 19882 Agent 触发 server 时代的
            # 无审批写执行面已随 DSH 迁移删除, 本门保留为注入缺失时的
            # 纵深防线).
            if schema is not None and getattr(schema, "side_effect", "read") != "read":
                logger.critical(
                    "AIIPCServer: 工具 %s 具有写副作用但未注入经 ApprovalGate 的 "
                    "dispatcher, fail-closed 拒绝 (XA-004)",
                    tool_name,
                )
                return {
                    "success": False,
                    "error": (
                        f"工具 {tool_name} 具有写副作用, 但 AIIPCServer 未注入经 "
                        "ApprovalGate 的 dispatcher — fail-closed 拒绝 (XA-004)"
                    ),
                }
            dispatcher = registry.invoke

        # H3-001 (2026-08-16): 服务端身份白名单 —— source/caller_role 是客户端
        # 自报字段, 直接透传即允许伪造 admin 绕过工具层 RBAC; 白名单在解包边界
        # fail-closed 校验 (None = 不校验, 兼容测试/非生产装配; 生产装配见
        # run_hft_engine). D-001: 判定抽为 _identity_denied.
        denied = self._identity_denied(source, caller_role)
        if denied is not None:
            return denied

        # source 与 caller_role 用 kwargs 传, 保持 ToolRegistry.invoke 签名一致
        try:
            # K-001: trace_id 进 ContextVar (dispatcher 可能是 ApprovalGate,
            # 其签名不收 trace_id —— ContextVar 是唯一不改各 dispatcher 签名的穿透方式)
            with use_trace_id(trace_id) if trace_id else contextlib.nullcontext():
                ret = dispatcher(tool_name, source=source, caller_role=caller_role, **args)  # type: ignore[arg-type]
                if asyncio.iscoroutine(ret):
                    ret = await ret
            if not isinstance(ret, dict):
                return {
                    "success": False,
                    "error": f"dispatcher_returned_non_dict: {type(ret).__name__}",
                }
            return ret
        except Exception as e:
            logger.exception("AIIPCServer: 工具 %s 调用异常", tool_name)
            return {"success": False, "error": str(e)}

    # ── 发送辅助 ─────────────────────────────────────────────────

    async def _send(self, writer: asyncio.StreamWriter, msg: AIMessage) -> None:
        # M-16 fix: 改用长度前缀帧协议写入
        payload = msg.to_json().encode("utf-8")
        if len(payload) > _FRAME_MAX_PAYLOAD:
            # H3-007 (2026-08-16): 出站帧与客户端入站上限对称 —— 超限帧对端
            # 读循环必然拒绝, 服务端不得产出 (事件帧由 publish_event 计失败,
            # 结果帧由 _send_result 预检回 result_too_large)
            raise ValueError(f"帧超限: {len(payload)} bytes > {_FRAME_MAX_PAYLOAD}")
        # H3-004: abort/close 之后 Linux 上 write+drain 可能静默成功
        # (数据进内核缓冲、本端不再抛 OSError), 死连接会被误计 delivered。
        # 用 ``is True`` 避免 MagicMock 测试桩的真值陷阱。
        is_closing = getattr(writer, "is_closing", None)
        if callable(is_closing) and is_closing() is True:
            raise ConnectionResetError("AI IPC writer already closing")
        transport = getattr(writer, "transport", None)
        transport_closing = (
            getattr(transport, "is_closing", None) if transport is not None else None
        )
        if callable(transport_closing) and transport_closing() is True:
            raise ConnectionResetError("AI IPC writer already closing")
        try:
            writer.write(_encode_frame(payload))
            await writer.drain()
        except OSError:
            # H3-004 + E-003 (2026-08-16): 写失败必须上抛 —— publish_event 依赖它
            # 计数失败并驱逐; 白名单式窄捕 (仅 ConnectionResetError/BrokenPipeError)
            # 漏掉 Windows WSAECONNABORTED (ConnectionAbortedError 10053) 等
            # OSError 族, 死连接在 Windows 生产平台被误计 delivered、驱逐永不
            # 生效。ConnectionReset/BrokenPipe/Aborted 均为 OSError 子类, 统一上抛。
            raise
        except Exception:
            logger.exception("AIIPCServer: 发送消息 %s 失败", msg.type)

    async def _send_result(
        self,
        writer: asyncio.StreamWriter,
        request_msg_id: str,
        evt_type: str,
        result: dict[str, Any],
        *,
        source: str = "hft",
    ) -> None:
        """发送工具/Agent 结果帧; 序列化失败/结果超帧上限均收敛为错误帧回写."""
        evt = AIMessage(
            type=evt_type,
            msg_id=_new_msg_id(),
            correlation_id=request_msg_id,
            ts_ns=_wall_ns(),
            source=source,
            payload={"result": result},
        )
        # E-007 (2026-08-16): 工具返回值含不可 JSON 序列化对象时 to_json 抛
        # TypeError —— 不得让其打穿 dispatch 杀整条连接 (对比: 工具调用异常
        # 已在 _invoke_tool 收敛), 收敛为 serialization_failed 错误帧。
        try:
            encoded = evt.to_json().encode("utf-8")
        except (TypeError, ValueError) as e:
            logger.warning(
                "AIIPCServer: %s 结果序列化失败, 回 serialization_failed (req=%s): %s",
                evt_type,
                request_msg_id,
                e,
            )
            await self._send_error(
                writer,
                correlation_id=request_msg_id,
                error=f"serialization_failed: 工具结果不可 JSON 序列化 ({type(e).__name__})",
            )
            return
        if len(encoded) > _FRAME_MAX_PAYLOAD:
            logger.warning(
                "AIIPCServer: %s 结果超 %d bytes, 回 result_too_large (req=%s)",
                evt_type,
                _FRAME_MAX_PAYLOAD,
                request_msg_id,
            )
            await self._send_error(
                writer,
                correlation_id=request_msg_id,
                error=f"result_too_large: 结果帧超过 {_FRAME_MAX_PAYLOAD} bytes 上限",
            )
            return
        await self._send(writer, evt)

    async def _send_invoke_result(
        self,
        writer: asyncio.StreamWriter,
        request_msg_id: str,
        result: dict[str, Any],
    ) -> None:
        await self._send_result(writer, request_msg_id, EVT_INVOKE_RESULT, result, source="hft")

    async def _send_execute_result(
        self,
        writer: asyncio.StreamWriter,
        request_msg_id: str,
        result: dict[str, Any],
    ) -> None:
        await self._send_result(writer, request_msg_id, EVT_EXECUTE_RESULT, result, source="hft")

    async def _send_error(
        self,
        writer: asyncio.StreamWriter,
        *,
        correlation_id: str | None,
        error: str,
    ) -> None:
        evt = AIMessage(
            type=EVT_ERROR,
            msg_id=_new_msg_id(),
            correlation_id=correlation_id,
            ts_ns=_wall_ns(),
            source="hft",
            payload={"error": error},
        )
        await self._send(writer, evt)


# ──────────────────────────────────────────────────────────────────
# Client (运行在 AI Service 进程内)
# ──────────────────────────────────────────────────────────────────


class AIIPCClient:
    """AI Service 端 AI IPC Client. 连接 HFT Engine 的 ``AIIPCServer``.

    用法
    ----
    ::

        client = AIIPCClient(caller_role="trader")
        await client.connect()
        result = await client.invoke_tool("get_quote", instrument_id="600519.SH")
        await client.close()

    所有调用通过 correlation_id 关联请求与响应, 支持并发 in-flight 调用.
    断线时已等待的 future 全部以 ``ConnectionResetError`` 完成.
    """

    def __init__(
        self,
        *,
        socket_path: str | None = None,
        caller_role: str | None = None,
        source: str = "ai",
        default_timeout_seconds: float = 30.0,
    ) -> None:
        self._socket_path = socket_path or default_ai_socket_path()
        self._caller_role = caller_role
        self._source = source
        self._default_timeout = default_timeout_seconds

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._read_task: asyncio.Task | None = None
        self._pending: dict[str, asyncio.Future[AIMessage]] = {}
        self._connected = asyncio.Event()
        self._closed = False
        # 事件订阅: handler(topic, data, msg) 回调列表 + 已订阅 topics
        # (重连后自动重发订阅, 上层无感)
        self._event_handlers: list[Callable[[str, dict[str, Any], AIMessage], Any]] = []
        self._subscribed_topics: list[str] | None = None
        # 异步 handler 产生的任务强引用 (防 GC 提前回收, 与 run_ai_service
        # _shutdown_tasks 同款手法)
        self._handler_tasks: set[asyncio.Task] = set()

    @property
    def socket_path(self) -> str:
        return self._socket_path

    @property
    def is_connected(self) -> bool:
        return self._connected.is_set() and not self._closed

    async def connect(self, *, timeout: float = 10.0) -> None:
        """建立连接 + 握手. 失败抛 OSError / asyncio.TimeoutError."""
        if self.is_connected:
            return
        # 重连兜底清理 (2026-08-08): read loop 退出时只在 finally 清
        # ``_connected`` 并挂起 pending future, **不关 writer** — 若直接覆盖
        # ``self._reader/_writer``, 旧 transport 滞留 (对端 FIN 后本端停留
        # CLOSE_WAIT, fd 泄漏至 GC; 半开场景更久), 旧 _read_task 的已完成
        # 引用也常驻. close() 幂等, 正常首连路径此处两个引用均为 None 零成本.
        if self._writer is not None or self._read_task is not None:
            logger.debug("AIIPCClient: connect() 前清理残留旧连接 (writer/read_task)")
            await self.close()
        if self._socket_path.startswith("tcp:"):
            host, port = _parse_tcp_endpoint(self._socket_path)
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(host=host, port=port),
                timeout=timeout,
            )
            _enable_tcp_nodelay(self._writer)  # type: ignore[arg-type]
        else:
            # Python 3.11+ 移除 asyncio.open_unix_connection，改用
            # loop.create_unix_connection + StreamReaderProtocol 组装读写流。
            loop = asyncio.get_running_loop()
            reader = asyncio.StreamReader()
            protocol = asyncio.StreamReaderProtocol(reader)
            transport, _ = await asyncio.wait_for(
                loop.create_unix_connection(lambda: protocol, path=self._socket_path),
                timeout=timeout,
            )
            self._reader = reader
            self._writer = asyncio.StreamWriter(transport, protocol, reader, loop)

        # 发送 hello
        hello = AIMessage(
            type=CMD_AI_HELLO,
            msg_id=_new_msg_id(),
            ts_ns=_wall_ns(),
            source=self._source,
            caller_role=self._caller_role,
            payload={
                "protocol_version": AI_PROTOCOL_VERSION,
                "min_peer_version": MIN_AI_PEER_VERSION,
                "client": "ai_service",
            },
        )
        await self._send(hello)

        # 等待 hello_ack
        try:
            # M-16 fix: 改用长度前缀帧协议读取
            raw = await asyncio.wait_for(_read_frame(self._reader), timeout=timeout)  # type: ignore[arg-type]
            # minimax-negpath-audit P1 二次修复: from_json 解析+校验纳入 try，
            # 确保任何解析/校验异常时 close() 被执行（避免连接泄漏）
            ack = AIMessage.from_json(raw.decode("utf-8", errors="replace"))
        except TimeoutError:
            await self.close()
            raise
        except asyncio.IncompleteReadError as exc:
            await self.close()
            raise ConnectionError("AI IPC: 握手时 server 关闭了连接") from exc
        except (ValueError, json.JSONDecodeError) as e:
            await self.close()
            raise ConnectionError(f"AI IPC: 握手消息格式无效: {e}") from e
        except OSError as e:
            await self.close()
            raise ConnectionError(f"AI IPC: 握手时连接异常: {e}") from e
        if ack.type == EVT_ERROR:
            await self.close()
            raise ConnectionError(f"AI IPC: 握手失败: {ack.payload.get('error')}")
        if ack.type != EVT_AI_HELLO_ACK:
            await self.close()
            raise ConnectionError(f"AI IPC: 预期 hello_ack, 收到 {ack.type!r}")
        peer_ver = int(ack.payload.get("protocol_version", 0))
        if peer_ver < MIN_AI_PEER_VERSION or peer_ver > AI_PROTOCOL_VERSION:
            await self.close()
            raise ConnectionError(
                f"AI IPC: 协议版本不兼容 server={peer_ver} client={AI_PROTOCOL_VERSION}"
            )

        # Phase 2 HMAC: server 要求时回 ai_auth
        hmac_required = bool(ack.payload.get("hmac_required"))
        challenge = str(ack.payload.get("challenge") or "")
        if hmac_required or challenge:
            try:
                from my_trader_pkg.ipc.messages import compute_ipc_hmac, get_ipc_secret
            except ImportError:
                from .messages import compute_ipc_hmac, get_ipc_secret
            secret = get_ipc_secret() or ""
            if not secret:
                await self.close()
                raise ConnectionError(
                    "AI IPC: server 要求 HMAC 但本端无 MT_IPC_SECRET / .ipc_secret"
                )
            if not challenge:
                await self.close()
                raise ConnectionError("AI IPC: hmac_required 但 hello_ack 缺 challenge")
            auth = AIMessage(
                type=CMD_AI_AUTH,
                msg_id=_new_msg_id(),
                ts_ns=_wall_ns(),
                source=self._source,
                caller_role=self._caller_role,
                payload={"hmac_response": compute_ipc_hmac(secret, challenge)},
            )
            await self._send(auth)
            try:
                auth_raw = await asyncio.wait_for(_read_frame(self._reader), timeout=timeout)  # type: ignore[arg-type]
                auth_ack = AIMessage.from_json(auth_raw.decode("utf-8", errors="replace"))
            except Exception as e:
                await self.close()
                raise ConnectionError(f"AI IPC: HMAC 认证交换失败: {e}") from e
            if auth_ack.type == EVT_ERROR:
                await self.close()
                raise ConnectionError(f"AI IPC: HMAC 认证失败: {auth_ack.payload.get('error')}")
            if auth_ack.type != EVT_AI_AUTH_ACK:
                await self.close()
                raise ConnectionError(f"AI IPC: 预期 ai_auth_ack, 收到 {auth_ack.type!r}")

        # 启动读循环
        self._connected.set()
        self._closed = False
        self._read_task = asyncio.create_task(self._read_loop(), name="ai_ipc_client_reader")
        logger.info("AIIPCClient: 已连接 %s (peer_version=%d)", self._socket_path, peer_ver)

        # 断线重连后自动恢复事件订阅 (订阅状态在 server 侧随连接销毁)
        if self._subscribed_topics is not None:
            resub = await self.subscribe_events(self._subscribed_topics)
            if not resub.get("success"):
                # Opus 审计 #1899 ②: 不静默降级 — 后台指数退避重试, 直到成功/断线
                logger.warning(
                    "AIIPCClient: 重连后恢复事件订阅失败 (%s), 转后台重试",
                    resub.get("error"),
                )
                task = asyncio.create_task(self._resubscribe_retry_loop())
                self._handler_tasks.add(task)
                task.add_done_callback(self._handler_tasks.discard)

    async def close(self) -> None:
        """主动关闭连接, 取消所有 pending future."""
        self._closed = True
        self._connected.clear()
        if self._read_task is not None:
            if not self._read_task.done():
                self._read_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._read_task
            # 已完成的 read task 也要清引用 (原仅在未 done 分支内置 None,
            # done 任务的 frame/result 引用会一直驻留到下次覆盖).
            self._read_task = None
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                logger.debug("AI IPC 关闭 writer 失败按忽略继续: %r", self._writer, exc_info=True)
                pass
            self._writer = None
        self._reader = None
        # 失败所有等待中的请求
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(ConnectionResetError("AI IPC: connection closed"))
        self._pending.clear()

    async def invoke_tool(
        self,
        tool_name: str,
        *,
        timeout: float | None = None,
        trace_id: str | None = None,
        **args: Any,
    ) -> dict[str, Any]:
        """调用一个 AI 工具, 返回工具结果 dict.

        Parameters
        ----------
        tool_name : str
            工具名 (必须在 HFT 端 ``ToolRegistry`` 中已注册).
        timeout : float, optional
            超时秒数; ``None`` 使用 ``default_timeout_seconds``.
        trace_id : str, optional
            端到端 trace_id, 贯穿 AI 决策链.
        **args
            工具参数, 透传到 handler.

        Returns
        -------
        dict
            工具返回值 (``{"success": bool, ...}``).
            协议错误 / 超时 / 断线时返回 ``{"success": False, "error": "..."}``.
        """
        if not self.is_connected:
            return {"success": False, "error": "not_connected"}
        msg_id = _new_msg_id()
        fut: asyncio.Future[AIMessage] = asyncio.get_running_loop().create_future()
        self._pending[msg_id] = fut

        msg = AIMessage(
            type=CMD_INVOKE_TOOL,
            msg_id=msg_id,
            ts_ns=_wall_ns(),
            source=self._source,
            caller_role=self._caller_role,
            trace_id=trace_id,
            payload={"tool": tool_name, "args": args},
        )
        try:
            await self._send(msg)
        except Exception as e:
            self._pending.pop(msg_id, None)
            # L-012: OS 级错误细节 (socket 路径/权限) 不得经 chat 出网 —
            # 只回分类短名, 详情仅进服务端日志.
            logger.warning("ai_bridge.invoke_tool: 发送失败 (%s)", e)
            return {"success": False, "error": "send_failed"}

        try:
            resp = await asyncio.wait_for(
                fut, timeout=timeout if timeout is not None else self._default_timeout
            )
        except TimeoutError:
            self._pending.pop(msg_id, None)
            return {"success": False, "error": "timeout"}
        except ConnectionResetError as e:
            logger.warning("ai_bridge.invoke_tool: 连接重置 (%s)", e)
            return {"success": False, "error": "conn_reset"}

        if resp.type == EVT_ERROR:
            return {"success": False, "error": str(resp.payload.get("error", "unknown"))}
        if resp.type == EVT_INVOKE_RESULT:
            result = resp.payload.get("result")
            if isinstance(result, dict):
                return result
            return {"success": False, "error": f"server_returned_non_dict: {type(result).__name__}"}
        return {"success": False, "error": f"unexpected_response_type: {resp.type!r}"}

    async def execute_approved(
        self,
        approval_id: str,
        *,
        timeout: float | None = None,
        trace_id: str | None = None,
    ) -> dict[str, Any]:
        """请求 HFT 对已人审记录执行真实工具 (CAS 抢占).

        仅转发执行; **不**做 approve. Web 路由应先 JWT 批准再调本方法.
        返回工具结果 dict, 或 ``{"success": False, "error": ...}`` (永不抛).
        """
        if not self.is_connected:
            return {"success": False, "error": "not_connected"}
        aid = str(approval_id or "").strip()
        if not aid:
            return {"success": False, "error": "approval_id_required"}
        msg_id = _new_msg_id()
        fut: asyncio.Future[AIMessage] = asyncio.get_running_loop().create_future()
        self._pending[msg_id] = fut
        payload: dict[str, Any] = {"approval_id": aid}
        # F-01/XA-005 (2026-08-16): 配置 execute 通道独立密钥时附 HMAC ——
        # 只有持 MT_IPC_EXEC_SECRET 的 Web Monitor 能构造有效帧.
        from my_trader_pkg.ipc.messages import compute_ipc_hmac, get_ipc_exec_secret

        exec_secret = get_ipc_exec_secret()
        if exec_secret:
            payload["exec_hmac"] = compute_ipc_hmac(exec_secret, aid)
        msg = AIMessage(
            type=CMD_EXECUTE_APPROVED,
            msg_id=msg_id,
            ts_ns=_wall_ns(),
            source=self._source,
            caller_role=self._caller_role,
            trace_id=trace_id,
            payload=payload,
        )
        try:
            await self._send(msg)
        except Exception as e:
            self._pending.pop(msg_id, None)
            return {"success": False, "error": f"send_failed: {e}"}
        try:
            resp = await asyncio.wait_for(
                fut, timeout=timeout if timeout is not None else self._default_timeout
            )
        except TimeoutError:
            self._pending.pop(msg_id, None)
            return {"success": False, "error": "timeout"}
        except ConnectionResetError as e:
            return {"success": False, "error": str(e)}
        if resp.type == EVT_ERROR:
            return {"success": False, "error": str(resp.payload.get("error", "unknown"))}
        if resp.type == EVT_EXECUTE_RESULT:
            result = resp.payload.get("result")
            if isinstance(result, dict):
                return result
            return {"success": False, "error": f"server_returned_non_dict: {type(result).__name__}"}
        return {"success": False, "error": f"unexpected_response_type: {resp.type!r}"}

    def on_event(self, handler: Callable[[str, dict[str, Any], AIMessage], Any]) -> None:
        """注册事件回调 ``handler(topic, data, raw_msg)``.

        - 同步 handler 直接在读循环内调用 (须轻量, 重活自行丢线程池);
        - 返回 coroutine 的 handler 会被 ``create_task`` 异步调度;
        - handler 抛异常只 log 不断链 (一个坏 handler 不影响其他 handler
          与读循环本身).
        """
        self._event_handlers.append(handler)

    async def subscribe_events(
        self,
        topics: list[str] | None = None,
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """订阅 server 侧事件推送. ``topics=None``/空 = 全部.

        返回 ``{"success": True, "topics": [...]}`` 或
        ``{"success": False, "error": ...}`` (协议错误 / 超时 / 断线, 永不抛).
        订阅状态被记住, 断线重连后自动重发.
        """
        if not self.is_connected:
            return {"success": False, "error": "not_connected"}
        want = [str(t) for t in (topics or [])]
        msg_id = _new_msg_id()
        fut: asyncio.Future[AIMessage] = asyncio.get_running_loop().create_future()
        self._pending[msg_id] = fut
        msg = AIMessage(
            type=CMD_SUBSCRIBE_EVENT,
            msg_id=msg_id,
            ts_ns=_wall_ns(),
            source=self._source,
            caller_role=self._caller_role,
            payload={"topics": want},
        )
        try:
            await self._send(msg)
        except Exception as e:
            self._pending.pop(msg_id, None)
            return {"success": False, "error": f"send_failed: {e}"}
        try:
            resp = await asyncio.wait_for(
                fut, timeout=timeout if timeout is not None else self._default_timeout
            )
        except TimeoutError:
            self._pending.pop(msg_id, None)
            return {"success": False, "error": "timeout"}
        except ConnectionResetError as e:
            return {"success": False, "error": str(e)}
        if resp.type == EVT_ERROR:
            return {"success": False, "error": str(resp.payload.get("error", "unknown"))}
        if resp.type != EVT_SUBSCRIBE_ACK:
            return {"success": False, "error": f"unexpected_response_type: {resp.type!r}"}
        self._subscribed_topics = want  # ack 成功才记, 供重连恢复
        return {"success": True, "topics": list(resp.payload.get("topics") or [])}

    async def health_check(self, *, timeout: float = 5.0) -> dict[str, Any]:
        """ping/pong 心跳."""
        if not self.is_connected:
            return {"alive": False, "error": "not_connected"}
        msg_id = _new_msg_id()
        fut: asyncio.Future[AIMessage] = asyncio.get_running_loop().create_future()
        self._pending[msg_id] = fut
        msg = AIMessage(
            type=CMD_HEALTH_CHECK,
            msg_id=msg_id,
            ts_ns=_wall_ns(),
            source=self._source,
            caller_role=self._caller_role,
            payload={},
        )
        try:
            await self._send(msg)
            resp = await asyncio.wait_for(fut, timeout=timeout)
            # H3-015d (2026-08-16): 非 pong 帧 (error 等) 不得误报存活
            if resp.type != EVT_HEALTH_PONG:
                self._pending.pop(msg_id, None)
                return {"alive": False, "error": f"unexpected_response_type: {resp.type!r}"}
            return {"alive": True, "rtt_ns": _wall_ns() - msg.ts_ns, "payload": resp.payload}
        except TimeoutError:
            self._pending.pop(msg_id, None)
            return {"alive": False, "error": "timeout"}
        except Exception as e:
            self._pending.pop(msg_id, None)
            return {"alive": False, "error": str(e)}

    # ── 内部 ─────────────────────────────────────────────────────

    async def _send(self, msg: AIMessage) -> None:
        if self._writer is None:
            raise ConnectionError("AI IPC: not connected")
        # M-16 fix: 改用长度前缀帧协议写入
        payload = msg.to_json().encode("utf-8")
        # E-004a (2026-08-16): 出站预检 —— 服务端读循环对超限帧的处理是回错误帧
        # 并继续 (E-004b), 但语义上超限请求本就不可达 (服务端会丢弃该帧);
        # 与服务端 _send 出站上限 (H3-007) 对称, 本地拒绝并让调用方按
        # send_failed/payload_too_large 收敛, 不占用通道往返。
        if len(payload) > _FRAME_MAX_PAYLOAD:
            raise ValueError(
                f"frame_too_large: 出站帧 {len(payload)} bytes 超上限 {_FRAME_MAX_PAYLOAD}"
            )
        self._writer.write(_encode_frame(payload))
        await self._writer.drain()

    async def _read_loop(self) -> None:
        """后台读循环: 收到消息按 correlation_id 投递给对应 future."""
        # P0-01 修复（2026-06-11）：assert 在 python -O 下被跳过，
        # 改为显式 None 检查，避免 reader 为 None 时 AttributeError 崩溃。
        if self._reader is None:
            logger.error("AIIPCClient: _read_loop 启动时 _reader 为 None，退出")
            self._connected.clear()
            return
        try:
            while not self._closed:
                # M-16 fix: 改用长度前缀帧协议读取
                try:
                    raw = await _read_frame(self._reader)
                except _FrameTooLarge as e:
                    # H3-007: 超限帧在可容忍范围已被完整消费, 跳帧继续; 超出
                    # 放弃上限 (未消费, 帧流已失对齐) 则判连接不可信, 退出
                    # 读循环由心跳重连兜底
                    if not e.drained:
                        logger.warning(
                            "AIIPCClient: 帧超限且超过放弃上限 (%d bytes), 连接不可信, 退出读循环",
                            e.length,
                        )
                        break
                    logger.warning("AIIPCClient: 超限帧已丢弃 (%d bytes), 继续读", e.length)
                    continue
                # H3-006 (2026-08-16): 非法帧 (根非对象/类型异常) 一律丢弃继续,
                # 不得让单帧畸形数据杀死读循环 (与服务端同口径)
                try:
                    msg = AIMessage.from_json(raw.decode("utf-8", errors="replace"))
                except Exception:
                    logger.warning("AIIPCClient: 收到非法帧, 丢弃 (读循环继续)")
                    continue
                cid = msg.correlation_id
                if cid and cid in self._pending:
                    fut = self._pending.pop(cid)
                    if not fut.done():
                        fut.set_result(msg)
                elif msg.type == EVT_EVENT:
                    self._dispatch_event(msg)
                else:
                    logger.debug(
                        "AIIPCClient: 收到未关联消息 type=%s msg_id=%s", msg.type, msg.msg_id
                    )
        except (asyncio.IncompleteReadError, ConnectionResetError):
            logger.debug("AI IPC 读循环对端断连按正常终止继续: %r", self._reader, exc_info=True)
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("AIIPCClient: 读循环异常")
        finally:
            self._connected.clear()
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionResetError("AI IPC: read loop terminated"))
            self._pending.clear()

    async def _resubscribe_retry_loop(self, *, max_attempts: int = 5) -> None:
        """重连后订阅恢复失败的后台重试 (指数退避 1/2/4/8/16s + jitter, 委托 RetryPolicy).

        终止条件: 订阅成功 / 连接已断 (下次 connect 会再走恢复) / 达到上限
        (log error, 留给下一次重连兜底). 不抛异常.
        """
        # 退避委托 common.retry.RetryPolicy (统一指数退避 + jitter, 避免多通道
        # 同时重连惊群). base_delay=1/backoff_factor=2/max_delay=16 与原手写
        # 1/2/4/8/16 数值等价, 额外启用 jitter (0-50%) 修补原实现无抖动缺陷.
        retry_policy = RetryPolicy(
            base_delay=1.0,
            backoff_factor=2.0,
            max_delay=16.0,
            jitter=True,
        )
        for attempt in range(1, max_attempts + 1):
            await asyncio.sleep(retry_policy.delay_for_attempt(attempt))
            if not self.is_connected or self._subscribed_topics is None:
                return  # 断线 → 下次 connect() 的恢复路径接管
            resub = await self.subscribe_events(self._subscribed_topics)
            if resub.get("success"):
                logger.info("AIIPCClient: 事件订阅已在后台重试中恢复")
                return
        logger.error(
            "AIIPCClient: 事件订阅重试 %d 次仍失败, 放弃 (下次重连再尝试); 期间事件推送不可达",
            max_attempts,
        )

    def _dispatch_event(self, msg: AIMessage) -> None:
        """把 server 推送的事件帧分发给注册 handler. 任何 handler 异常不断链."""
        topic = str(msg.payload.get("topic", ""))
        data_raw = msg.payload.get("data")
        data: dict[str, Any] = data_raw if isinstance(data_raw, dict) else {}
        for handler in list(self._event_handlers):
            try:
                ret = handler(topic, data, msg)
                if asyncio.iscoroutine(ret):
                    task = asyncio.get_running_loop().create_task(ret)
                    self._handler_tasks.add(task)
                    task.add_done_callback(self._handler_tasks.discard)
            except Exception:
                logger.exception("AIIPCClient: 事件 handler 异常 (topic=%s), 已隔离", topic)


__all__ = [
    "AI_PROTOCOL_VERSION",
    "CMD_AI_AUTH",
    "CMD_AI_HELLO",
    "CMD_EXECUTE_APPROVED",
    "CMD_HEALTH_CHECK",
    "CMD_INVOKE_TOOL",
    "CMD_SUBSCRIBE_EVENT",
    "EVT_AI_AUTH_ACK",
    "EVT_AI_HELLO_ACK",
    "EVT_ERROR",
    "EVT_EVENT",
    "EVT_EXECUTE_RESULT",
    "EVT_HEALTH_PONG",
    "EVT_INVOKE_RESULT",
    "EVT_SUBSCRIBE_ACK",
    "MIN_AI_PEER_VERSION",
    "AIIPCClient",
    "AIIPCServer",
    "AIMessage",
    "ToolDispatcher",
    "default_ai_socket_path",
]
