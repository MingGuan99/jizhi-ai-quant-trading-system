"""AI Tool Registry —— 全局工具注册表（单例）.

提供工具的注册、发现、调用、schema 导出等核心功能。
所有 AI 工具通过此注册表暴露给 LLM / Web UI / CLI / MCP。

从 python/ai_tools/ 新建（AI 原生平台架构：下沉同质化功能为 AI 工具）.

Phase 1 S1.1 扩展（2026-05-14）
==============================
- ``invoke()`` 接受 ``source`` 标签 (``human`` / ``strategy`` / ``ai``),
  纯审计字段, **不引入逻辑分支** —— 避免分支预测污染 HFT 域代码.
- 入参速率限制 (``rate_limit``) —— 在调用前做滑动窗口校验,
  超限直接返回 ``{"success": False, "error": "rate_limited"}``, 不投递给 handler.
- RBAC 范围 (``rbac_scope``) —— ``caller_role`` 不在 scope 列表内时拒绝.
- 调用钩子 (``register_invocation_hook``) —— 供 S1.7 ``ai_decision.jsonl``
  审计 / Prometheus 指标 / 跨进程 trace 接入.
- 启动时自动跑 ``schema.validate()``, 违规拒绝注册 (fail-fast).

红线对应 (AI_NATIVE_PLATFORM_ARCHITECTURE.md)
============================================
- R1: registry 自身在 AI Service 进程内, 不进入 HFT Engine 热路径
- R2: invoke() 仅通过 IPC 桥接到 BridgeActor, 不直接持有 NT 对象
- R3: ``venue_aware=True`` 工具不改变 RBAC 语义 —— 权限一律由 ``rbac_scope``
  列表裁决 (venue_aware 仅标记「需感知双通道」, 见 schema.py 字段说明)
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any, Literal

from my_trader_pkg.ai_tools.schema import (
    ToolSchema,
    parse_rate_limit,
    to_anthropic_tools,
    to_mcp_tools,
    to_openai_functions,
)

logger = logging.getLogger("hx.ai_tools")

# 工具处理函数类型
ToolHandler = Callable[..., Awaitable[dict[str, Any]]]

# 调用源标签 —— 纯审计用途, 不影响 invoke 逻辑分支
InvocationSource = Literal["human", "strategy", "ai"]

# AR-11: 限速预算的合法来源池 —— 类型层 Literal 之外, 运行时跨进程自报的
# source 经此池收敛; 池外一律落共享 "other" 桶 (审计记录的 source 字段不受影响,
# 仅限速 key 收敛). "hft"/"ai_service"/"web" 为 ipc_dispatcher / ai_bridge 现行值.
_RATE_LIMIT_SOURCE_POOL = frozenset({"human", "strategy", "ai", "hft", "ai_service", "web"})

# 调用钩子签名: (tool_name, source, args, result, latency_ns) -> None / Awaitable[None]
# 钩子异常不应阻断 invoke 主流程, 只 log.exception()
InvocationHook = Callable[..., Any]


# ──────────────────────────────────────────────────────────────────
# 速率限制器 (滑动窗口, 最小实现)
# ──────────────────────────────────────────────────────────────────


class _RateLimiter:
    """滑动窗口速率限制器（每工具一个实例).

    使用 deque 存储最近 N 次调用时间戳; 每次 ``check_and_record``
    清理过期窗口外的时间戳, 然后判断窗口内调用次数是否超限.

    线程/协程安全说明
    -----------------
    单事件循环内 (asyncio) 协程切换是合作式的, ``check_and_record`` 自身
    是同步函数, 不会被打断. 跨线程调用需调用者外部加锁.
    """

    __slots__ = ("_calls", "_count", "_window_seconds")

    def __init__(self, count: int, window_seconds: float) -> None:
        self._count = count
        self._window_seconds = window_seconds
        self._calls: deque[float] = deque(maxlen=count + 1)

    def check_and_record(self, *, now: float | None = None) -> bool:
        """判断是否允许调用; 允许则记录时间戳.

        Returns
        -------
        bool
            ``True`` = 允许调用, ``False`` = 超限拒绝.
        """
        ts = now if now is not None else time.monotonic()
        cutoff = ts - self._window_seconds
        # 清理过期时间戳
        while self._calls and self._calls[0] < cutoff:
            self._calls.popleft()
        if len(self._calls) >= self._count:
            return False
        self._calls.append(ts)
        return True

    def current_usage(self, *, now: float | None = None) -> tuple[int, int]:
        """返回 ``(当前窗口内调用次数, 上限)``, 用于监控."""
        ts = now if now is not None else time.monotonic()
        cutoff = ts - self._window_seconds
        while self._calls and self._calls[0] < cutoff:
            self._calls.popleft()
        return len(self._calls), self._count


# ──────────────────────────────────────────────────────────────────
# ToolRegistry
# ──────────────────────────────────────────────────────────────────


class ToolRegistry:
    """全局 AI 工具注册表（单例）.

    生命周期：
    - Engine 启动时通过各 tools/*.py 的 ``register_all()`` 注册
    - 运行时通过 ``invoke(name, source=..., caller_role=..., **kwargs)`` 调用
    - 导出时通过 ``to_openai_functions()`` / ``to_anthropic_tools()`` /
      ``to_mcp_tools()`` 生成 LLM schema

    Schema v2 行为约束 (Phase 1 S1.1)
    ---------------------------------
    - 注册时跑 ``schema.validate()``, 违规直接 ``ValueError`` (fail-fast).
    - 调用时按 ``rate_limit`` 做滑动窗口校验, 超限返回错误而非抛异常.
    - 调用时按 ``rbac_scope`` 校验 ``caller_role`` (空 scope = 不限).
    - 调用前后触发已注册的 invocation hooks (用于审计 / 指标 / trace).
    """

    def __init__(self) -> None:
        self._tools: dict[str, ToolSchema] = {}
        self._handlers: dict[str, ToolHandler] = {}
        # JR-009: handler 签名缓存 —— invoke 时按需注入 caller_role (仅显式
        # 声明该参数的 handler 收到), 供写工具把反馈/审计归属到真实调用身份.
        self._handler_sigs: dict[str, inspect.Signature | None] = {}
        # A-015: 限速预算按 (工具, 调用来源) 隔离 —— 单一来源(如失控的 AI)耗尽
        # 配额不得挤兑其它来源 (human/strategy) 的正常调用
        self._rate_cfgs: dict[str, tuple[int, float]] = {}
        self._rate_limiters: dict[tuple[str, str], _RateLimiter] = {}
        self._hooks: list[InvocationHook] = []
        # fire-and-forget hook task 强引用容器: CPython 事件循环对 task 仅持弱引用,
        # 不保存引用可能被 GC 静默回收, hook 协程半途消失且无日志 (H-13 同构;
        # 范式对齐 ai_bridge._handler_tasks / backtest_scheduler._background_tasks).
        self._hook_bg_tasks: set[asyncio.Task[None]] = set()

    # ------------------------------------------------------------------
    # 注册 / 查询
    # ------------------------------------------------------------------

    def register(self, schema: ToolSchema, handler: ToolHandler) -> None:
        """注册一个 AI 工具.

        Parameters
        ----------
        schema : ToolSchema
            工具描述（名称、参数 schema、返回值 schema、分类等）.
        handler : ToolHandler
            异步处理函数，签名为 ``async def handler(**kwargs) -> dict``.
            返回值格式：``{"success": bool, ...}``.

        Raises
        ------
        ValueError
            (1) 同名工具重复注册; (2) schema.validate() 失败.

        License Gate (Edition A/B/C 三发行版, 架构 §6.4)
        ===============================================
        - License Gate 已初始化时, 调用 ``assert_ai_tool_allowed(name)``
          做白名单校验; 不在 license 允许集合内的工具会被**静默跳过**注册
          并 log.info ("license-filtered"), 让 LLM 看到的工具列表已经是
          剪裁后的版本 — 没有"看见但无权调用"的歧义.
        - License Gate 未初始化 (开发/单元测试) → 不做过滤.
        """
        name = schema.name
        if name in self._tools:
            raise ValueError(f"AI tool {name!r} already registered")

        # v2: fail-fast 校验 schema 一致性 (R1/R3 约束)
        violations = schema.validate()
        if violations:
            raise ValueError(f"AI tool {name!r} schema 自检失败: " + "; ".join(violations))

        # ── License Gate: edition 白名单过滤 (架构 §6.4) ─────────────────
        # 静默跳过 vs 抛错的取舍: 选择"静默跳过 + log", 因为不同 edition 的
        # tools/*.py 是同一份代码 (减少代码分叉); 启动时按 license 过滤是合理路径,
        # 而不是 license 配置错误.
        try:
            from my_trader_pkg.common.license import current as _license_current

            gate = _license_current()
            if gate is not None and not gate.features.ai_tool_allowed(name):
                logger.info(
                    "AI tool license-filtered: %s (edition=%s, not in allowlist)",
                    name,
                    gate.features.edition,
                )
                return
        except ImportError:
            # license 模块不可用 (e.g. 跑 web 子模块单测), 不做过滤
            logger.debug("license 模块不可用, 跳过 edition 过滤: tool=%s", name, exc_info=True)
            pass

        self._tools[name] = schema
        self._handlers[name] = handler
        try:
            self._handler_sigs[name] = inspect.signature(handler)
        except (TypeError, ValueError):
            # 无法内省的 handler (C 扩展 / 奇怪装饰器): 不注入 caller_role
            self._handler_sigs[name] = None

        # v2: 解析 rate_limit 配置, 按 (工具, 来源) 首次调用时惰性建限速器
        # (A-015: 各来源独立预算窗口)
        rate_cfg = parse_rate_limit(schema.rate_limit)
        if rate_cfg is not None:
            self._rate_cfgs[name] = rate_cfg

        logger.info(
            "AI tool registered: %s (cat=%s, conf=%s, lat=%s, side=%s, venue_aware=%s, rate=%s)",
            name,
            schema.category,
            schema.require_confirmation,
            schema.latency_class,
            schema.side_effect,
            schema.venue_aware,
            schema.rate_limit or "-",
        )

    def get_schema(self, name: str) -> ToolSchema | None:
        """按名称获取工具 schema."""
        return self._tools.get(name)

    def list_tools(
        self,
        category: str | None = None,
        include_confirm: bool | None = None,
        latency_class: str | None = None,
        venue_aware: bool | None = None,
    ) -> list[ToolSchema]:
        """列出已注册工具, 可按多维度过滤.

        Parameters
        ----------
        category : str, optional
            按分类过滤.
        include_confirm : bool, optional
            True 只返回需确认的，False 只返回不需确认的, None 不过滤.
        latency_class : str, optional
            按延迟分级过滤 (``read_snapshot`` / ``ai_decision`` / ``hft_path``).
        venue_aware : bool, optional
            是否仅返回 venue_aware 工具.

        Returns
        -------
        list[ToolSchema]
        """
        result = list(self._tools.values())
        if category:
            result = [t for t in result if t.category == category]
        if include_confirm is not None:
            result = [t for t in result if t.require_confirmation == include_confirm]
        if latency_class is not None:
            result = [t for t in result if t.latency_class == latency_class]
        if venue_aware is not None:
            result = [t for t in result if t.venue_aware == venue_aware]
        return result

    def list_categories(self) -> list[str]:
        """列出所有工具分类."""
        return sorted({t.category for t in self._tools.values()})

    # ------------------------------------------------------------------
    # LLM Schema 导出
    # ------------------------------------------------------------------

    def to_openai_functions(
        self,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        """生成 OpenAI function calling 兼容的工具列表."""
        schemas = self.list_tools(category=category)
        return to_openai_functions(schemas, category=None)

    def to_anthropic_tools(
        self,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        """生成 Anthropic Claude tool use 兼容的工具列表."""
        schemas = self.list_tools(category=category)
        return to_anthropic_tools(schemas, category=None)

    def to_mcp_tools(
        self,
        category: str | None = None,
    ) -> list[dict[str, Any]]:
        """生成 MCP (Model Context Protocol) 兼容的工具列表."""
        schemas = self.list_tools(category=category)
        return to_mcp_tools(schemas, category=None)

    # ------------------------------------------------------------------
    # 调用钩子 (v2: 供 S1.7 审计 / Prometheus / trace 接入)
    # ------------------------------------------------------------------

    def register_invocation_hook(self, hook: InvocationHook) -> None:
        """注册调用钩子. 每次 ``invoke()`` 完成后会调用所有钩子.

        签名: ``hook(*, tool_name, source, args, result, latency_ns) -> None | Awaitable[None]``

        - 钩子异常被 catch 并 log, 不影响 invoke 主流程.
        - 同步钩子直接调用; 异步钩子用 ``asyncio.create_task`` fire-and-forget,
          避免阻塞 invoke 返回.
        """
        if hook not in self._hooks:
            self._hooks.append(hook)
            logger.info("AI tool invocation hook registered: %s", getattr(hook, "__name__", hook))

    def _fire_hooks(
        self,
        *,
        tool_name: str,
        source: InvocationSource,
        args: dict[str, Any],
        result: dict[str, Any],
        latency_ns: int,
        caller_role: str | None = None,
        trace_id: str | None = None,
    ) -> None:
        # J57-14 (2026-09-22): 旧实现用 except TypeError 试探旧签名 (7 参 → 6 参
        # → 5 参逐级重调), 钩子**体内**抛的 TypeError 会被误判为签名不匹配而
        # 重复调用 —— 审计钩子最多执行 3 次 (重复记事件)。改为 inspect.signature
        # 预解析: 按钩子声明形参一次性适配 kwargs, 每钩子至多调用一次;
        # 钩子体异常 (含 TypeError) 只发生一次并被外层记录。
        all_kwargs: dict[str, Any] = {
            "tool_name": tool_name,
            "source": source,
            "args": args,
            "result": result,
            "latency_ns": latency_ns,
            "caller_role": caller_role,
            "trace_id": trace_id,
        }
        for hook in self._hooks:
            try:
                ret = hook(**self._adapt_hook_kwargs(hook, all_kwargs))
                if asyncio.iscoroutine(ret):
                    try:
                        loop = asyncio.get_running_loop()
                        task = loop.create_task(
                            _safe_await(ret, hook_name=getattr(hook, "__name__", "hook"))
                        )
                        self._hook_bg_tasks.add(task)
                        task.add_done_callback(self._hook_bg_tasks.discard)
                    except RuntimeError:
                        # 没有正在跑的 loop, 在 sync 上下文里直接关闭 coro 避免警告
                        ret.close()
            except Exception:
                logger.exception(
                    "AI tool invocation hook %s 抛异常", getattr(hook, "__name__", hook)
                )

    @staticmethod
    def _adapt_hook_kwargs(hook: Any, all_kwargs: dict[str, Any]) -> dict[str, Any]:
        """按钩子签名一次性过滤 kwargs (J57-14 签名预解析).

        - 声明 ``**kwargs`` (VAR_KEYWORD) → 全量透传;
        - 只声明部分已知键 → 只传声明过的键 (兼容 S1.1 五参旧签名与不含
          trace_id / caller_role 的中间形态, 等价于旧三级回退的最终落点);
        - 签名不可内省 (C 内建等) → 全量透传, 失败由外层统一记录 (不重试);
        - 钩子要求我们给不出的形参 → 调用抛 TypeError, 外层记录一次
          (旧实现会连调 3 次后同样失败, 现不再重复执行副作用)。
        """
        try:
            params = inspect.signature(hook).parameters
        except (TypeError, ValueError):
            return all_kwargs
        if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
            return all_kwargs
        return {k: v for k, v in all_kwargs.items() if k in params}

    # ------------------------------------------------------------------
    # 运行时调用
    # ------------------------------------------------------------------

    async def invoke(
        self,
        name: str,
        /,
        *,
        source: InvocationSource = "ai",
        caller_role: str | None = None,
        trace_id: str | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """AI 调用工具的统一切入点.

        Parameters
        ----------
        name : str
            工具名，与注册时一致. **position-only** — 避免与工具自身参数
            schema 里的 ``name`` 字段撞名 (kg_add_entity 等会传 ``name="X"``
            作为工具参数; approvals.py 用 ``**args`` 解包也会触发).

        Why position-only
        -----------------
        Sprint 3-A 引入 ``kg_add_entity`` 需要把实体显示名作为 ``name=`` kwarg
        传给 handler. 没有 ``/`` 时 Python 会把 kwarg ``name`` 解释成本函数的第一个
        位置-或-关键字参数, 与 positional ``name="kg_add_entity"`` 冲突 ::

            TypeError: invoke() got multiple values for argument 'name'

        把 ``name`` 改成 position-only 后, kwarg ``name=`` 顺利落入 ``**kwargs``,
        给 handler 透传. 全仓所有 invoke 调用都用 positional name, 无破坏.
        source : InvocationSource
            调用源标签 ``"human"`` / ``"strategy"`` / ``"ai"``;
            纯审计字段, **不引入逻辑分支**, 避免分支预测污染.
            默认 ``"ai"``.
        caller_role : str, optional
            调用者角色 (``"trader"`` / ``"admin"`` / ``"pm"`` 等),
            用于 RBAC 校验. ``None`` 视为匿名 (仅能调用 ``rbac_scope`` 为空的工具).
        trace_id : str, optional
            显式 trace_id (一般由 Agent / Web 请求层透传). 不传时,
            从 ``tracing.get_trace_id_or("")`` 自动捡 ContextVar 中的值,
            让 ``ai_decision.jsonl`` 可按 trace_id 聚合完整决策链 (架构 §4.4).
        **kwargs
            工具参数，必须与 ``ToolSchema.parameters`` 一致.

        Returns
        -------
        dict
            工具执行结果，至少包含 ``success`` 字段.
            速率限制 / RBAC 失败时返回 ``{"success": False, "error": "..."}``,
            不抛异常.
        """
        t0 = time.perf_counter_ns()
        if trace_id is None:
            # 软依赖: 没装 tracing 模块也能跑 (e.g. 极简测试环境)
            try:
                from my_trader_pkg.common.tracing import get_trace_id_or

                trace_id = get_trace_id_or("") or None
            except Exception:
                trace_id = None

        schema = self._tools.get(name)
        if schema is None:
            result = {"success": False, "error": f"Unknown tool: {name!r}"}
            self._fire_hooks(
                tool_name=name,
                source=source,
                args=kwargs,
                result=result,
                latency_ns=time.perf_counter_ns() - t0,
                caller_role=caller_role,
                trace_id=trace_id,
            )
            return result

        # ── RBAC: rbac_scope 非空时, caller_role 必须在 scope 内 ──────
        if schema.rbac_scope and (caller_role is None or caller_role not in schema.rbac_scope):
            result = {
                "success": False,
                "error": f"rbac_denied: tool {name!r} requires role in {schema.rbac_scope!r}, "
                f"caller={caller_role!r}",
            }
            logger.warning(
                "AI tool %s RBAC 拒绝: caller=%r scope=%r",
                name,
                caller_role,
                schema.rbac_scope,
            )
            self._fire_hooks(
                tool_name=name,
                source=source,
                args=kwargs,
                result=result,
                latency_ns=time.perf_counter_ns() - t0,
                caller_role=caller_role,
                trace_id=trace_id,
            )
            return result

        # ── 速率限制 (A-015: 预算按 (工具, 来源) 隔离) ────────────────
        # AR-11: source 为跨进程自报字符串 (IPC 帧 / MCP 客户端), 无运行时枚举
        # 约束 —— 未知 source 一律收敛到共享 "other" 桶, 防止 (a) 伪造多 source
        # 无限新建限速器条目 (b) 每换一个 source 名就重置限速预算
        rate_cfg = self._rate_cfgs.get(name)
        limiter: _RateLimiter | None = None
        if rate_cfg is not None:
            rate_src = source if source in _RATE_LIMIT_SOURCE_POOL else "other"
            key = (name, rate_src)
            limiter = self._rate_limiters.get(key)
            if limiter is None:
                limiter = self._rate_limiters[key] = _RateLimiter(*rate_cfg)
        if limiter is not None and not limiter.check_and_record():
            used, cap = limiter.current_usage()
            result = {
                "success": False,
                "error": f"rate_limited: tool {name!r} ({used}/{cap} within window)",
            }
            logger.warning("AI tool %s rate-limited: %d/%d", name, used, cap)
            self._fire_hooks(
                tool_name=name,
                source=source,
                args=kwargs,
                result=result,
                latency_ns=time.perf_counter_ns() - t0,
                caller_role=caller_role,
                trace_id=trace_id,
            )
            return result

        handler = self._handlers.get(name)
        if handler is None:
            result = {"success": False, "error": f"Tool {name!r} has no handler"}
            self._fire_hooks(
                tool_name=name,
                source=source,
                args=kwargs,
                result=result,
                latency_ns=time.perf_counter_ns() - t0,
                caller_role=caller_role,
                trace_id=trace_id,
            )
            return result

        # ── 调用 handler ─────────────────────────────────────────────
        try:
            logger.debug(
                "AI tool invoke: %s source=%s caller=%s params=%s",
                name,
                source,
                caller_role,
                _redact(kwargs),
            )
            handler_kwargs = dict(kwargs)
            sig = self._handler_sigs.get(name)
            if caller_role is not None and sig is not None and "caller_role" in sig.parameters:
                handler_kwargs["caller_role"] = caller_role
            raw = handler(**handler_kwargs)
            if asyncio.iscoroutine(raw):
                raw = await raw
            if isinstance(raw, dict):
                result = raw
                logger.debug("AI tool result: %s success=%s", name, result.get("success"))
            else:
                # handler 返回非 dict 视为协议违规
                result = {
                    "success": False,
                    "error": f"handler returned non-dict: {type(raw).__name__}",
                }
        except Exception as e:
            logger.exception("AI tool %s failed: %s", name, e)
            result = {"success": False, "error": str(e)}

        self._fire_hooks(
            tool_name=name,
            source=source,
            args=kwargs,
            result=result,
            latency_ns=time.perf_counter_ns() - t0,
            caller_role=caller_role,
            trace_id=trace_id,
        )
        return result

    # ------------------------------------------------------------------
    # 统计
    # ------------------------------------------------------------------

    def stats(self) -> dict[str, Any]:
        """注册表统计信息."""
        tools = list(self._tools.values())
        categories: dict[str, int] = {}
        latency_classes: dict[str, int] = {}
        side_effects: dict[str, int] = {}
        confirm_count = 0
        venue_aware_count = 0
        rate_limited_count = 0
        for t in tools:
            categories[t.category] = categories.get(t.category, 0) + 1
            latency_classes[t.latency_class] = latency_classes.get(t.latency_class, 0) + 1
            side_effects[t.side_effect] = side_effects.get(t.side_effect, 0) + 1
            if t.require_confirmation:
                confirm_count += 1
            if t.venue_aware:
                venue_aware_count += 1
            if t.rate_limit:
                rate_limited_count += 1

        return {
            "total_tools": len(tools),
            "categories": categories,
            "latency_classes": latency_classes,
            "side_effects": side_effects,
            "require_confirmation_count": confirm_count,
            "venue_aware_count": venue_aware_count,
            "rate_limited_count": rate_limited_count,
            "hooks_count": len(self._hooks),
            "tool_names": sorted(self._tools.keys()),
        }


# ──────────────────────────────────────────────────────────────────
# 辅助
# ──────────────────────────────────────────────────────────────────


async def _safe_await(coro: Awaitable[Any], *, hook_name: str) -> None:
    """fire-and-forget 异步钩子, 异常只记日志不传播."""
    try:
        await coro
    except Exception:
        logger.exception("AI tool invocation hook %s (async) 抛异常", hook_name)


def _redact(kwargs: dict[str, Any]) -> dict[str, Any]:
    """脱敏敏感参数（password / token 等）供日志输出."""
    sensitive_keys = {"password", "token", "api_key", "secret", "hmac_key"}
    return {k: ("***" if k.lower() in sensitive_keys else v) for k, v in kwargs.items()}


# ──────────────────────────────────────────────────────────────────
# 全局单例
# ──────────────────────────────────────────────────────────────────
_tool_registry: ToolRegistry | None = None


def get_tool_registry() -> ToolRegistry:
    """获取全局 AI 工具注册表单例."""
    global _tool_registry
    if _tool_registry is None:
        _tool_registry = ToolRegistry()
    return _tool_registry


def reset_tool_registry() -> None:
    """重置全局单例 (仅测试使用)."""
    global _tool_registry
    _tool_registry = None


__all__ = [
    "InvocationHook",
    "InvocationSource",
    "ToolHandler",
    "ToolRegistry",
    "get_tool_registry",
    "reset_tool_registry",
]
