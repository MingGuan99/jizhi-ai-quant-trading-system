"""B2 统一动态审计事件模型 + Emitter（dyn_audit 地基层）.

设计原则：
- 本地优先（Local-first）：JSONL → SQLite → 可选 Kafka，不依赖外部服务
- 热路径零开销：emit() 仅 dict 构建 + 原子 seq，写盘走内部锁
- fail-safe：emit 永不抛异常，写盘/sink 故障仅计数不阻塞
- 12 类 Category 覆盖全业务域

Schema v1::

    {
        "v": 1,
        "seq": <monotonic int>,
        "ts_ns": <time.time_ns()>,
        "process": <process_name>,
        "trace_id": <str>,
        "category": <CAT_*>,
        "event": <str>,
        "severity": <SEV_*>,
        "payload": {...}
    }
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger("hx.dyn_audit")

# ── Schema 版本 ──────────────────────────────────────────────────────
SCHEMA_VERSION = 1

# ── 12 类 Category ───────────────────────────────────────────────────
CAT_ORDER = "ORDER"
CAT_RISK = "RISK"
CAT_RECONCILE = "RECONCILE"
CAT_DATA_QUALITY = "DATA_QUALITY"
CAT_EXEC_QUALITY = "EXEC_QUALITY"
CAT_CONFIG = "CONFIG"
CAT_AI_DECISION = "AI_DECISION"
CAT_SECURITY = "SECURITY"
CAT_DR_DRILL = "DR_DRILL"
CAT_ALERT = "ALERT"
CAT_SIGNAL = "SIGNAL"
CAT_META = "META"

ALL_CATEGORIES: set[str] = {
    CAT_ORDER,
    CAT_RISK,
    CAT_RECONCILE,
    CAT_DATA_QUALITY,
    CAT_EXEC_QUALITY,
    CAT_CONFIG,
    CAT_AI_DECISION,
    CAT_SECURITY,
    CAT_DR_DRILL,
    CAT_ALERT,
    CAT_SIGNAL,
    CAT_META,
}

# ── 4 级 Severity ────────────────────────────────────────────────────
SEV_INFO = "INFO"
SEV_WARN = "WARN"
SEV_ERROR = "ERROR"
SEV_CRITICAL = "CRITICAL"

ALL_SEVERITIES: set[str] = {SEV_INFO, SEV_WARN, SEV_ERROR, SEV_CRITICAL}

# ── 脱敏字段集 ───────────────────────────────────────────────────────
# CMNA-01 (anchor-wave3): 本表不再是唯一防线 —— _sanitize_payload 委托
# common.sanitization.sanitize_dict（权威源：token 序列匹配 + 全键注册表，
# 覆盖 feishu_webhook/access_token/error_reporting.dsn/jwt_secret/mobile 等
# 本表历史漏检形态）。本表保留为纯 stdlib 兜底路径（sanitization import
# 失败时使用），并显式声明为**弱于**权威源。
_SENSITIVE_KEYS: set[str] = {
    "password",
    "secret",
    "token",
    "api_key",
    "apikey",
    "private_key",
    "credential",
    "session_id",
    "webhook",
    "dsn",
}
_MASK = "***"


def _apply_floor_mask(obj: Any) -> Any:
    """递归补遮权威源未命中的**精确地板集键**（IND-07, 独立审计 #6874）.

    原实现只在 ``_sanitize_payload`` 里遍历 ``out.keys()``（顶层）⇒ 嵌套一层的
    ``apikey`` 两侧都漏：权威源 ``sanitize_dict`` 靠 token 序列匹配，对无下划线的
    ``apikey`` 不命中；地板集补遮又只看顶层 ⇒ 明文进 dyn_audit JSONL。

    只覆盖「仍是明文字符串」的值 —— 权威源已打掩码/指纹的（值里带 ``*``）一律
    不动，避免把 CMNA-01 的 account 类**指纹掩码**退化成无差别 ``***``（那会
    丢掉同账户跨事件的可关联性）。就地修改并返回 ``obj``。
    """
    if isinstance(obj, dict):
        for k, v in list(obj.items()):
            if isinstance(k, str) and k.lower() in _SENSITIVE_KEYS:
                if not (isinstance(v, str) and "*" in v):
                    obj[k] = _MASK
            else:
                _apply_floor_mask(v)
    elif isinstance(obj, list):
        for item in obj:
            _apply_floor_mask(item)
    return obj


def _sanitize_payload(obj: Any) -> Any:
    """递归脱敏 payload 中的敏感字段（CMNA-01: 委托权威源 sanitize_dict）.

    历史缺陷：本地 8 词精确匹配弱于 common.sanitization 的 token 序列匹配 +
    注册表全键集，`feishu_webhook`/`access_token` 等键明文落盘 dyn_audit JSONL
    （2026-09-21 泄漏教训只修了源头未修地漏）。dict 载荷优先委托权威实现
    （其 _walk 对嵌套 dict/list-of-dict 同样递归；account 类键按权威语义打
    指纹掩码 —— 审计面隐私增强，钉子随之强化）；随后用本地地板集对权威源
    未覆盖的精确键（如 `apikey` 无下划线形态）**递归**补遮（IND-07）。
    顶层非 dict 或 import 失败回落本地表（兜底路径不得反噬审计主链）。
    """
    if isinstance(obj, dict):
        try:
            from my_trader_pkg.common.sanitization import sanitize_dict as _sd

            out = _sd(obj)
            if isinstance(out, dict):
                _apply_floor_mask(out)
            return out
        except Exception:  # BLE001 已在 ruff ignore 列表 —— 兜底路径不得反噬审计主链
            logger.debug("_sanitize_payload 委托 sanitize_dict 失败, 回落本地表", exc_info=True)
    if isinstance(obj, dict):
        return {
            k: (_MASK if k.lower() in _SENSITIVE_KEYS else _sanitize_payload(v))
            for k, v in obj.items()
        }
    if isinstance(obj, (list, tuple)):
        return [_sanitize_payload(item) for item in obj]
    return obj


# ── 轻量 JSONL Writer ────────────────────────────────────────────────


def _audit_max_bytes() -> int:
    """dyn_audit JSONL 体积上限（ConfigManager 单源，与 commands.log 同口径）."""
    from my_trader_pkg.configs import get_config

    try:
        return get_config().get_int("audit.max_bytes", 100 * 1024 * 1024)
    except Exception:
        return 100 * 1024 * 1024


def _audit_backup_count() -> int:
    """dyn_audit JSONL 备份代数上限（ConfigManager 单源）."""
    from my_trader_pkg.configs import get_config

    try:
        return get_config().get_int("audit.backup_count", 30)
    except Exception:
        return 30


def _audit_retention_days() -> int:
    """dyn_audit JSONL 保留天数（ConfigManager 单源）."""
    from my_trader_pkg.configs import get_config

    try:
        return get_config().get_int("audit.retention_days", 200)
    except Exception:
        return 200


class _DynAuditWriter:
    """内部 JSONL 写入器（带脱敏、线程安全、体积受控）.

    轮转口径收敛（2026-09-18，LOGS-R1）
    ----------------------------------
    旧实现是裸 ``open(path, "a")`` 纯追加：**无体积上限、无轮转、无跨进程锁**，
    生产 ``logs/dyn_audit_events.jsonl`` 无界增长至 652.9 MB（超过配置 max_bytes
    的 13 倍），且磁盘上没有任何备份代 —— 说明从未轮转过。这违反
    ``authority_sources.md`` L27「新增审计写入路径必须复用 common.audit，
    禁止直接 open(...,'a')」。

    现委托 ``common.audit.AuditWriter``，与 commands.log / config_audit.jsonl
    共用同一套「跨进程文件锁 + 体积轮转 + 过期清理 + HMAC」体系。
    与 ``AuditWriter.write_jsonl`` 一致，脱敏仍由本类负责
    （``already_sanitized`` 语义透传，防二次脱敏破坏调用方已签名内容）。
    """

    def __init__(
        self,
        log_path: Path,
        *,
        max_bytes: int | None = None,
        backup_count: int | None = None,
        retention_days: int | None = None,
    ) -> None:
        from my_trader_pkg.common.audit import AuditWriter

        self._log_path = log_path
        self._log_path.parent.mkdir(parents=True, exist_ok=True)
        self._writer = AuditWriter(
            log_dir=str(self._log_path.parent),
            log_name=self._log_path.name,
            max_bytes=max_bytes if max_bytes is not None else _audit_max_bytes(),
            backup_count=(backup_count if backup_count is not None else _audit_backup_count()),
            retention_days=(
                retention_days if retention_days is not None else _audit_retention_days()
            ),
            # 尺寸判定必须每写必查: 旧 AuditWriter 的计数门槛(check_every 次)
            # 对低频大写入者等于关闭轮转(实测 commands.log 滞停 44 天)。
            # dyn_audit 是审计取证链, 体积正确性优先于吞吐, 故 check_every=1。
            check_every=1,
        )

    def write_jsonl(self, record: dict[str, Any], *, already_sanitized: bool = False) -> None:
        """写入一条 JSONL 记录（线程安全、跨进程安全、尺寸受控）.

        ``raise_on_error=True``：保持收敛前的失败可见语义 ——
        ``DynAuditEmitter.emit`` 依赖捕获异常累加 ``_write_fail_count``，
        若此处吞掉则该健康计数恒为 0（独立审计 P1）。告警仍照发。
        """
        if not already_sanitized:
            record = _sanitize_payload(record)
        self._writer.write_jsonl(record, already_sanitized=True, raise_on_error=True, compact=True)


# ── DynAuditEmitter ──────────────────────────────────────────────────


class DynAuditEmitter:
    """统一动态审计事件发射器.

    Parameters
    ----------
    process_name : str
        进程标识（如 "engine", "web", "worker"）.
    log_dir : str | Path
        JSONL 输出目录.
    heartbeat_interval : float
        心跳间隔秒数。0 = 禁用心跳.
    auto_start : bool
        创建时自动 start()（发 PROCESS_START + 启动心跳）.
    """

    def __init__(
        self,
        process_name: str = "engine",
        log_dir: str | Path = "logs",
        heartbeat_interval: float = 30.0,
        auto_start: bool = True,
    ) -> None:
        self._process = process_name
        self._log_dir = Path(log_dir)
        self._heartbeat_interval = heartbeat_interval

        # 原子 seq（线程安全）
        self._seq = 0
        self._seq_lock = threading.Lock()

        # 统计
        self._emit_count = 0
        self._write_fail_count = 0

        # JSONL writer
        self._writer: _DynAuditWriter = _DynAuditWriter(self._log_dir / "dyn_audit_events.jsonl")

        # SQLite sink（可选）
        self._sqlite_sink: Callable[[dict[str, Any]], None] | None = None

        # 心跳线程
        self._hb_thread: threading.Thread | None = None
        self._hb_stop = threading.Event()

        # trace_id 获取（contextvars 或 fallback）
        self._trace_id_fn: Callable[[], str] = lambda: ""

        if auto_start:
            self.start()

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def log_dir(self) -> Path:
        """审计事件流落盘目录（公共只读口，供接线层同源解析 JSONL 路径）。"""
        return self._log_dir

    @property
    def emit_count(self) -> int:
        return self._emit_count

    @property
    def write_fail_count(self) -> int:
        return self._write_fail_count

    @property
    def current_seq(self) -> int:
        with self._seq_lock:
            return self._seq

    @property
    def heartbeat_interval(self) -> float:
        """心跳发射间隔（秒），0 表示禁用。"""
        return self._heartbeat_interval

    # ── 核心 emit ────────────────────────────────────────────────

    def emit(
        self,
        category: str,
        event: str,
        severity: str = SEV_INFO,
        payload: dict[str, Any] | None = None,
        trace_id: str = "",
    ) -> int:
        """发射一条审计事件。永不抛异常.

        Returns
        -------
        int
            分配给本事件的单调递增 seq.
        """
        seq = self._next_seq()
        ts_ns = time.time_ns()

        record: dict[str, Any] = {
            "v": SCHEMA_VERSION,
            "seq": seq,
            "ts_ns": ts_ns,
            "process": self._process,
            "trace_id": trace_id or self._get_trace_id(),
            "category": category,
            "event": event,
            "severity": severity,
            "payload": payload or {},
        }

        # 写 JSONL（fail-safe）
        try:
            self._writer.write_jsonl(record, already_sanitized=False)
            self._emit_count += 1
        except Exception:
            self._write_fail_count += 1

        # SQLite sink（fail-safe，不阻塞）
        if self._sqlite_sink is not None:
            with contextlib.suppress(Exception):
                self._sqlite_sink(record)

        return seq

    # ── 生命周期 ─────────────────────────────────────────────────

    def start(self) -> None:
        """启动 emitter：发 PROCESS_START + 启动心跳线程."""
        self.emit(
            CAT_META,
            "PROCESS_START",
            SEV_INFO,
            {"process": self._process},
        )
        if self._heartbeat_interval > 0:
            self._hb_stop.clear()
            self._hb_thread = threading.Thread(
                target=self._heartbeat_loop,
                name=f"dyn-audit-hb-{self._process}",
                daemon=True,
            )
            self._hb_thread.start()

    def stop(self) -> None:
        """停止 emitter：停心跳 + 发 PROCESS_STOP."""
        self._hb_stop.set()
        if self._hb_thread is not None:
            self._hb_thread.join(timeout=2.0)
            self._hb_thread = None
        self.emit(
            CAT_META,
            "PROCESS_STOP",
            SEV_INFO,
            {"process": self._process},
        )

    # ── SQLite sink ──────────────────────────────────────────────

    def set_sqlite_sink(self, sink: Callable[[dict[str, Any]], None]) -> None:
        """注册 SQLite sink 回调（每条事件调用一次）."""
        self._sqlite_sink = sink

    # ── 内部 ─────────────────────────────────────────────────────

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _get_trace_id(self) -> str:
        try:
            return self._trace_id_fn()
        except Exception:
            return ""

    def _heartbeat_loop(self) -> None:
        """心跳线程主体."""
        while not self._hb_stop.is_set():
            self._hb_stop.wait(self._heartbeat_interval)
            if self._hb_stop.is_set():
                break
            self.emit(
                CAT_META,
                "HEARTBEAT",
                SEV_INFO,
                {
                    "seq": self.current_seq,
                    "rss_mb": self._get_rss_mb(),
                },
            )

    @staticmethod
    def _get_rss_mb() -> float:
        """获取当前进程 RSS（MB）. 无 psutil 时返回 0."""
        try:
            import psutil

            return psutil.Process().memory_info().rss / (1024 * 1024)
        except Exception:
            return 0.0


# ── 全局单例 ─────────────────────────────────────────────────────────

_global_emitter: DynAuditEmitter | None = None
_global_lock = threading.Lock()

_AGGREGATOR_TRUE_TOKENS = {"1", "true", "yes", "on"}


def _aggregator_enabled() -> bool:
    """R5-02 (2026-09-20): ``MT_ALERT_AGGREGATOR_ENABLED`` 开关判定（默认关，fail-safe）."""
    import os

    return (
        os.environ.get("MT_ALERT_AGGREGATOR_ENABLED", "").strip().lower() in _AGGREGATOR_TRUE_TOKENS
    )


class _AggregatedAuditEmitter:
    """R5-02 (2026-09-20): AlertAggregator 治理包装 emitter.

    与 ``DynAuditEmitter.emit`` 签名对齐，把 dyn_audit 出口（A 出口）统一经过
    AlertAggregator（去重/限频/severity 自动升级）；CRITICAL 透传语义由
    Aggregator 自带。属性（emit_count/current_seq/_hb_stop 等）代理到底层
    raw emitter，既有消费者零感知。被治理吞掉的事件不分配新 seq。
    """

    def __init__(self, raw_emitter: DynAuditEmitter, aggregator: Any) -> None:
        self._raw = raw_emitter
        self._aggregator = aggregator

    # ── 签名对齐 ────────────────────────────────────────────────
    def emit(
        self,
        category: str,
        event: str,
        severity: str = SEV_INFO,
        payload: dict[str, Any] | None = None,
        trace_id: str = "",
    ) -> int:
        self._aggregator.process(category, event, severity, payload)
        return self._raw.current_seq

    # ── 属性代理 ────────────────────────────────────────────────
    @property
    def emit_count(self) -> int:
        return self._raw.emit_count

    @property
    def current_seq(self) -> int:
        return self._raw.current_seq

    @property
    def aggregator(self) -> Any:
        return self._aggregator

    @property
    def raw_emitter(self) -> DynAuditEmitter:
        return self._raw

    def __getattr__(self, name: str) -> Any:
        # 其余属性（_hb_stop / heartbeat_interval / snapshot 等）一律代理到 raw
        return getattr(self._raw, name)


def get_dyn_audit_emitter(**kwargs: Any) -> DynAuditEmitter:
    """获取全局 DynAuditEmitter 单例.

    首次调用可传 kwargs 初始化；后续调用返回同一实例.
    R5-02 (2026-09-20): ``MT_ALERT_AGGREGATOR_ENABLED=1`` 时返回
    AlertAggregator 治理包装版（Aggregator 显式注入 raw emitter，
    不回取本工厂，避免循环）。
    """
    global _global_emitter
    if _global_emitter is None:
        with _global_lock:
            if _global_emitter is None:
                raw = DynAuditEmitter(**kwargs)
                if _aggregator_enabled():
                    from my_trader_pkg.common.alert_aggregator import AlertAggregator

                    _global_emitter = _AggregatedAuditEmitter(  # type: ignore[assignment]
                        raw, AlertAggregator(emitter=raw)
                    )
                else:
                    _global_emitter = raw
    # 双检锁之后 mypy 仍把模块级全局视为 `DynAuditEmitter | None`(它不做跨语句收窄),
    # 而走到此处该不变量必成立 ⇒ 显式断言把它写进代码, **不是** 类型忽略注释。
    assert _global_emitter is not None
    return _global_emitter


def reset_dyn_audit_emitter_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_emitter
    with _global_lock:
        if _global_emitter is not None:
            with contextlib.suppress(Exception):
                _global_emitter._hb_stop.set()
        _global_emitter = None


__all__ = [
    "ALL_CATEGORIES",
    "ALL_SEVERITIES",
    "CAT_AI_DECISION",
    "CAT_ALERT",
    "CAT_CONFIG",
    "CAT_DATA_QUALITY",
    "CAT_DR_DRILL",
    "CAT_EXEC_QUALITY",
    "CAT_META",
    "CAT_ORDER",
    "CAT_RECONCILE",
    "CAT_RISK",
    "CAT_SECURITY",
    "CAT_SIGNAL",
    "SCHEMA_VERSION",
    "SEV_CRITICAL",
    "SEV_ERROR",
    "SEV_INFO",
    "SEV_WARN",
    "DynAuditEmitter",
    "get_dyn_audit_emitter",
    "reset_dyn_audit_emitter_for_tests",
]
