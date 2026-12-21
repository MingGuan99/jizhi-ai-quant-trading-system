"""AI 工具调用审计 (Phase 1 S1.7, 2026-05-15).

每次 ``ToolRegistry.invoke`` 通过注册的 invocation hook 写入一行 JSON 到
``ai_decision.jsonl``, 含 HMAC-SHA256 签名以防篡改.

WORM 双写 (Sprint 1-B, 2026-05-18)
----------------------------------
对于声明 ``audit_level=="worm"`` 的工具, 除了 ``ai_decision.jsonl`` 还会
**同时**追加一条 :class:`common.worm.WORMRecord` 到 WORM 链
(``logs/ai_decision_worm.jsonl``), 用 HMAC 链做"删除 / 篡改 / 插入"探测.
通过 :func:`install_worm_sink_hook` 在 registry 上额外挂一个 hook.

文件位置
========
- 默认: ``logs/ai_decision.jsonl``
- 可由 ``MT_AI_AUDIT_LOG_DIR`` 覆盖目录, ``MT_AI_AUDIT_LOG_NAME`` 覆盖文件名

HMAC 密钥
=========
- 环境变量 ``MT_AUDIT_HMAC_KEY`` (与 ``commands.log`` / ``risk_audit.jsonl`` 同源)
- 未设置 → 仅写明文, ``_hmac_sig`` 字段为空字符串 (但仍可前向校验 prev_hash 链)

记录格式 (单行 JSON)
====================
::

    {
        "ts": "2026-05-15T12:34:56.789+00:00",  # ISO UTC, ms 精度
        "trace_id": "3f9ab1c2",            # tracing.ContextVar 或 invoke() 显式传入,
                                           # 为空字符串时表示无 trace 上下文 (e.g.
                                           # CLI 直接调用). 同一 trace_id 的多行
                                           # 组成一条完整决策链, 供 /api/ai/explain.
        "tool_name": "submit_order",
        "source": "ai",
        "caller_role": "trader",
        "args": {... sanitized ...},
        "success": true,
        "error": null,                     # 失败时含 error 字符串
        "latency_ms": 12.3,
        "pid": 12345,
        "host": "trader-01",
        "seq": 42,                         # 进程内单调递增
        "_hmac_sig": "<hex>"               # HMAC(key, json_without_sig)
    }

红线对应
========
- **架构 §4.4 决策溯源链**: ``ai_decision.jsonl`` 是关键的输入侧记录,
  与 ``commands.log`` / ``risk_audit.jsonl`` 配合, 一个 ``trace_id`` 可重放
  完整决策链.
- **R1**: hook 在 ToolRegistry 调用完毕后才 fire, 异步落盘 (非阻塞 HFT 路径).
- **架构 §3.3 铁律 1**: 写工具 invoke 时也走这个 hook, 提供"AI 究竟下了什么单"的可审计证据.

不在本模块范围
==============
- 文件级 WORM 归档: ``audit_worm_uploader.py`` 把 ai_decision.jsonl 整体推 S3/Azure
- 记录级 WORM 离线验证: ``scripts/worm_verify.py`` 走 ``common.worm.verify_chain``
"""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import itertools
import json
import logging
import os
import socket
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_int, env_str, env_str_raw
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir

logger = logging.getLogger("hx.ai_tools.audit")

_HMAC_KEY_ENV: str = "MT_AUDIT_HMAC_KEY"


# ──────────────────────────────────────────────────────────────────
# AuditWriter 单例 (复用 common.audit 的文件锁 + 轮转)
# ──────────────────────────────────────────────────────────────────

_writer_lock = threading.Lock()
_writer: Any | None = None
_seq_counter = itertools.count(start=1)

# 同次 invoke 内多个 hook (ai_decision_audit_hook + worm_sink_hook) 共享同一条 record
# 的容器 —— 用 thread-local 而非 module dict, 避免跨线程错乱; 同线程内
# registry._fire_hooks 顺序调用 hook, 中间不 await, 所以 thread-local 足够.
# 关键属性: 两个 sink 拿到 **完全相同** 的 ts_ns / seq / sig, worm_verify --dual
# 才能稳定匹配 (tool_name, ts_ns) 对.
_invocation_cache = threading.local()


def _resolve_log_dir() -> str:
    explicit = env_str("MT_AI_AUDIT_LOG_DIR", "")
    if explicit:
        return explicit
    # Arch-01 P0-02: MT_WEB_LOG_DIR 已注册到 schema (web.log_dir), 走 env_str 统一收敛
    # (env 第一优先级保证 monkeypatch.setenv 生效, ConfigManager 第二回退).
    log_dir = env_str("MT_WEB_LOG_DIR", "").strip()
    if log_dir:
        return log_dir
    # 默认: 项目根的 logs/
    return str(runtime_log_dir(root=Path(__file__).resolve().parents[2]))


def _writer_snapshot() -> Any | None:
    """读取单例引用（独立函数 = 每次真实重读全局，避免双检锁内层分支被窄化误判）."""
    return _writer


def get_ai_decision_writer() -> Any:
    """获取 ``ai_decision.jsonl`` 的 :class:`AuditWriter` 单例.

    复用 ``common.audit.AuditWriter`` 的文件锁 / 轮转 / 清理逻辑.
    """
    global _writer
    if _writer is not None:
        return _writer
    with _writer_lock:
        # 双检锁内重读全局（经快照函数真实重读）：外层的 None 窄化不外溢，
        # 内层分支既保留并发语义，也让静态检查可证明其可达。
        writer = _writer_snapshot()
        if writer is not None:
            return writer
        from my_trader_pkg.common.audit import AuditWriter

        log_name = env_str("MT_AI_AUDIT_LOG_NAME", "ai_decision.jsonl")
        _writer = AuditWriter(
            log_dir=_resolve_log_dir(),
            log_name=log_name,
            max_bytes=env_int("MT_AI_AUDIT_MAX_BYTES", 50 * 1024 * 1024),
            backup_count=env_int("MT_AI_AUDIT_BACKUP", 30),
            retention_days=env_int("MT_AI_AUDIT_RETENTION_DAYS", 365),
            check_every=env_int("MT_AI_AUDIT_CHECK_EVERY", 200),
        )
        return _writer


def reset_ai_decision_writer() -> None:
    """测试辅助: 清掉单例引用."""
    global _writer
    with _writer_lock:
        _writer = None


# ──────────────────────────────────────────────────────────────────
# HMAC 签名
# ──────────────────────────────────────────────────────────────────


def _hmac_key() -> bytes | None:
    raw = env_str_raw(_HMAC_KEY_ENV)
    if not raw:
        return None
    return raw.encode("utf-8")


def _sign_record_inplace(record: dict[str, Any]) -> dict[str, Any]:
    """计算 record 的 HMAC-SHA256 (剔除 ``_hmac_sig`` 后再签) 并写回.

    返回相同 dict, 调用方可链式使用.
    """
    record.pop("_hmac_sig", None)
    key = _hmac_key()
    if key is None:
        record["_hmac_sig"] = ""
        return record
    payload = json.dumps(
        record, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
    ).encode("utf-8")
    record["_hmac_sig"] = hmac.new(key, payload, hashlib.sha256).hexdigest()
    return record


def hmac_key_configured() -> bool:
    """本进程是否配置了 HMAC 验签密钥 (K-012, 2026-08-16).

    供读侧 (web_monitor explain 路由) 区分「未验」与「破链」: 记录带签名
    而读进程缺 key 时, verify_record 恒 False, 直接展示会全链假篡改警报.
    """
    return _hmac_key() is not None


def verify_record(record: dict[str, Any]) -> bool:
    """离线验证 ``_hmac_sig`` 是否匹配 record 其他字段.

    密钥未配置时全部视为 ``True`` (无签等价于明文未篡改, 调用方需配合 file
    hash + WORM 校验完整性).
    """
    sig = record.get("_hmac_sig")
    if not sig:
        return _hmac_key() is None
    key = _hmac_key()
    if key is None:
        return False
    clone = dict(record)
    clone.pop("_hmac_sig", None)
    payload = json.dumps(
        clone, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
    ).encode("utf-8")
    expected = hmac.new(key, payload, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, str(sig))


# ──────────────────────────────────────────────────────────────────
# Hook 工厂
# ──────────────────────────────────────────────────────────────────


_HOST_NAME: str = ""


def _hostname() -> str:
    global _HOST_NAME
    if _HOST_NAME:
        return _HOST_NAME
    try:
        _HOST_NAME = socket.gethostname()
    except Exception:
        _HOST_NAME = "unknown"
    return _HOST_NAME


def _invocation_key(tool_name: str, args: dict[str, Any], latency_ns: int) -> tuple:
    """同次 invoke 的唯一标识 — registry 传给所有 hook 同一份 args 引用, 故 id(args) 稳定."""
    return (str(tool_name), int(latency_ns), id(args))


def _build_audit_record(
    *,
    tool_name: str,
    source: str,
    args: dict[str, Any],
    result: dict[str, Any],
    latency_ns: int,
    caller_role: str | None,
    trace_id: str | None,
    audit_level: str | None,
    use_cache: bool = True,
) -> dict[str, Any]:
    """组装一条决策审计 record (双写共用, 保证两侧字段口径一致).

    缓存复用
    --------
    同一次 ``ToolRegistry.invoke`` 内 ai_decision hook 和 worm_sink hook 都会
    走这里 — 用 :data:`_invocation_cache` (thread-local) 让第二次调用直接
    取第一次的 record. 这样两侧的 ``ts_ns`` / ``seq`` / 签名完全一致,
    ``worm_verify --dual`` 能稳定按 ``(tool_name, ts_ns)`` 匹配.

    audit_level 注入策略: 若 cached record 没有该字段, 第二个 hook 在拿到
    缓存时会就地补字段 (不影响 ai_decision sink 的 HMAC, 因为 HMAC 已经在
    第一个 hook 里算并加进 record).
    """
    cache_key = _invocation_key(tool_name, args, latency_ns)
    if use_cache:
        cached_key = getattr(_invocation_cache, "key", None)
        cached_rec: dict[str, Any] | None = getattr(_invocation_cache, "record", None)
        if cached_key == cache_key and cached_rec is not None:
            if audit_level is not None and "audit_level" not in cached_rec:
                cached_rec["audit_level"] = str(audit_level)
            return cached_rec

    from my_trader_pkg.common.sanitization import sanitize_dict

    sanitized_args = sanitize_dict(args or {})
    effective_trace_id: str = trace_id or ""
    if not effective_trace_id:
        try:
            from my_trader_pkg.common.tracing import get_trace_id_or

            effective_trace_id = get_trace_id_or("")
        except Exception:
            effective_trace_id = ""
    record: dict[str, Any] = {
        "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "trace_id": effective_trace_id,
        "tool_name": str(tool_name),
        "source": str(source or ""),
        "caller_role": caller_role,
        "args": sanitized_args,
        "success": bool(result.get("success", False)) if isinstance(result, dict) else False,
        "error": (
            str(result.get("error", ""))
            if isinstance(result, dict) and not result.get("success", False)
            else None
        ),
        "pending_approval_id": (
            result.get("pending_approval_id") if isinstance(result, dict) else None
        ),
        "latency_ms": round(latency_ns / 1e6, 3),
        "pid": os.getpid(),
        "host": _hostname(),
        "seq": next(_seq_counter),
        "ts_ns": time.time_ns(),
    }
    if audit_level is not None:
        record["audit_level"] = str(audit_level)
    if use_cache:
        # AR-04: 缓存仅服务于"同一次 invoke 的两个 hook 共享同一条 record";
        # 独立事件 (record_event 早退留痕) 必须传 use_cache=False ——
        # 否则同 args 对象/地址复用时命中旧 record, 新事件内容被旧值串写
        _invocation_cache.key = cache_key
        _invocation_cache.record = record
    return record


def _resolve_audit_level(
    getter: Callable[[str], str | None] | None,
    tool_name: str,
) -> str | None:
    if getter is None:
        return None
    try:
        return getter(tool_name)
    except Exception:
        logger.debug("audit_level 解析异常 tool=%s (按 None 处理)", tool_name)
        return None


def make_ai_audit_hook(
    *,
    writer: Any | None = None,
    get_audit_level: Callable[[str], str | None] | None = None,
) -> Any:
    """构造 invocation hook. 调用方需通过 ``registry.register_invocation_hook`` 注册.

    Parameters
    ----------
    writer :
        覆盖默认的 ``ai_decision.jsonl`` writer (测试用).
    get_audit_level :
        ``tool_name -> "none" / "log" / "worm" / None``. 提供时记录会带上
        ``audit_level`` 字段, 让离线脚本能按级别过滤. ``None`` 表示老行为
        (不写该字段).

    钩子签名兼容老调用方: 接受 ``**_`` 吞掉未识别的额外参数 (例如
    ``caller_role`` 在不同版本 registry 中可能可选)."""

    def _hook(
        *,
        tool_name: str,
        source: str,
        args: dict[str, Any],
        result: dict[str, Any],
        latency_ns: int,
        caller_role: str | None = None,
        trace_id: str | None = None,
        **_: Any,
    ) -> None:
        try:
            record = _build_audit_record(
                tool_name=tool_name,
                source=source,
                args=args,
                result=result,
                latency_ns=latency_ns,
                caller_role=caller_role,
                trace_id=trace_id,
                audit_level=_resolve_audit_level(get_audit_level, tool_name),
            )
            _sign_record_inplace(record)
            w = writer or get_ai_decision_writer()
            # already_sanitized=True: record 的 args 已在 _build_audit_record
            # 经 sanitize_dict 脱敏并据此签名;write_jsonl 若再二次脱敏(非幂等)
            # 会改变 args 致 verify_record 恒判篡改(审计完整性 bug, 2026-06-16).
            w.write_jsonl(record, already_sanitized=True)
        except Exception:
            # XA-039 (2026-08-16): 审批执行链的监管级对账依赖本文件 —— 写盘失败
            # 从 exception 升级为 critical (告警通道可见), 不阻断 invoke 的口径不变.
            logger.critical(
                "AI audit hook 写盘异常, ai_decision 对账缺失 (tool=%s)", tool_name, exc_info=True
            )

    _hook.__name__ = "ai_decision_audit_hook"
    return _hook


def _registry_audit_level_getter(registry: Any) -> Callable[[str], str | None]:
    """构造 ``tool_name -> audit_level`` 闭包. registry 没注册该工具时返回 None."""

    def _get(tool_name: str) -> str | None:
        schema = registry._tools.get(tool_name) if hasattr(registry, "_tools") else None
        if schema is None:
            return None
        return getattr(schema, "audit_level", None)

    return _get


def install_ai_audit_hook(registry: Any | None = None, *, writer: Any | None = None) -> Any:
    """便利函数: 在指定 registry 上注册审计 hook, 返回 hook 引用 (供测试卸载).

    幂等: 同一 registry 重复调用只注册一次.
    """
    if registry is None:
        from my_trader_pkg.ai_tools.registry import get_tool_registry

        registry = get_tool_registry()

    # 用 hasattr 判幂等
    existing = getattr(registry, "_ai_audit_hook_installed", None)
    if existing is not None:
        return existing

    hook = make_ai_audit_hook(
        writer=writer,
        get_audit_level=_registry_audit_level_getter(registry),
    )
    registry.register_invocation_hook(hook)
    with contextlib.suppress(Exception):
        registry._ai_audit_hook_installed = hook  # type: ignore[union-attr]
    logger.info("AI audit hook 已注册到 ToolRegistry (ai_decision.jsonl)")
    return hook


# ──────────────────────────────────────────────────────────────────
# WORM 双写 sink (Sprint 1-B)
# ──────────────────────────────────────────────────────────────────


def make_worm_sink_hook(
    *,
    store: Any,
    get_audit_level: Callable[[str], str | None],
) -> Any:
    """构造把 ``audit_level=="worm"`` 工具调用双写到 :class:`WORMStore` 的 hook.

    Parameters
    ----------
    store :
        实现 ``append(payload: dict) -> WORMRecord`` 协议的对象,
        通常是 :class:`common.worm.LocalWORMStore`.
    get_audit_level :
        ``tool_name -> audit_level`` 闭包; 决定哪些工具走 WORM.

    异常处理
    --------
    WORM 写盘失败**不阻断 invoke**, 仅 logger.exception 记录, 监控应通过
    ``logger`` + Prometheus 抓取异常率告警. 这条 hook 与 ai_decision.jsonl
    hook 解耦 — 任何一个失败不影响另一个.
    """

    def _hook(
        *,
        tool_name: str,
        source: str,
        args: dict[str, Any],
        result: dict[str, Any],
        latency_ns: int,
        caller_role: str | None = None,
        trace_id: str | None = None,
        **_: Any,
    ) -> None:
        level = _resolve_audit_level(get_audit_level, tool_name)
        if level != "worm":
            return
        try:
            record = _build_audit_record(
                tool_name=tool_name,
                source=source,
                args=args,
                result=result,
                latency_ns=latency_ns,
                caller_role=caller_role,
                trace_id=trace_id,
                audit_level=level,
            )
            # WORM record 用同样的 sanitized payload, HMAC 由 store 内部加链.
            store.append(record)
        except Exception:
            logger.exception("WORM sink 写盘异常 (tool=%s)", tool_name)

    _hook.__name__ = "worm_sink_hook"
    return _hook


def install_worm_sink_hook(
    registry: Any | None = None,
    *,
    store: Any | None = None,
) -> Any:
    """便利函数: 在 registry 上注册 WORM sink, 返回 hook 引用.

    幂等: 同一 registry 重复调用只注册一次. ``store`` 缺省走
    :func:`common.worm.build_local_worm_store` 的单例.
    """
    if registry is None:
        from my_trader_pkg.ai_tools.registry import get_tool_registry

        registry = get_tool_registry()

    existing = getattr(registry, "_worm_sink_hook_installed", None)
    if existing is not None:
        return existing

    if store is None:
        from my_trader_pkg.common.worm import build_local_worm_store

        store = build_local_worm_store()

    hook = make_worm_sink_hook(
        store=store,
        get_audit_level=_registry_audit_level_getter(registry),
    )
    registry.register_invocation_hook(hook)
    with contextlib.suppress(Exception):
        registry._worm_sink_hook_installed = hook  # type: ignore[union-attr]
    logger.info("WORM sink hook 已注册到 ToolRegistry (audit_level=='worm' 工具双写)")
    return hook


def record_event(
    *,
    tool_name: str,
    source: str,
    args: dict[str, Any],
    result: dict[str, Any],
    caller_role: str | None = None,
    trace_id: str | None = None,
    audit_level: str | None = None,
    writer: Any | None = None,
) -> None:
    """ApprovalGate 早退路径 (unknown tool / 抢占失败) 的审计留痕 (A-013).

    这些路径不触达 ``ToolRegistry.invoke``, 因此 invocation hook 不会 fire;
    但审计要点要求覆盖**每次**工具调用尝试 (含拒绝), 故此处直写
    ``ai_decision.jsonl`` (HMAC 签名口径与 hook 完全一致).
    写盘失败仅记日志, 不阻断审批主流程.
    """
    try:
        record = _build_audit_record(
            tool_name=tool_name,
            source=source,
            args=args or {},
            result=result,
            latency_ns=0,
            caller_role=caller_role,
            trace_id=trace_id,
            audit_level=audit_level,
            use_cache=False,
        )
        _sign_record_inplace(record)
        w = writer or get_ai_decision_writer()
        w.write_jsonl(record, already_sanitized=True)
    except Exception:
        logger.exception("record_event 审计写盘异常 (tool=%s)", tool_name)


__all__ = [
    "get_ai_decision_writer",
    "install_ai_audit_hook",
    "install_worm_sink_hook",
    "make_ai_audit_hook",
    "make_worm_sink_hook",
    "record_event",
    "reset_ai_decision_writer",
    "verify_record",
]
