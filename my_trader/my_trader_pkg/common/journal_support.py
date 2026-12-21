"""journal_support — AI 域 journal 模块的公共落盘基建（H-04，2026-05-20）.

定位
====
``ab_live`` / ``shadow`` / ``rlhf`` / ``counterfactual`` 四个 ``journal.py``
此前各自复制了三段近乎逐字相同的代码:

1. log 落盘目录解析（``HX_{PREFIX}_LOG_DIR`` → ``MT_WEB_LOG_DIR`` → ``<repo>/logs``）
2. ``common.audit.AuditWriter`` 的双检锁单例工厂
3. JSONL 流式读取 + 坏行跳过 + 时间窗过滤

本模块把这三段收敛为参数化的权威实现. 各 journal 改为保留原函数名/签名的
薄委托, 下游 import 与测试零改动.

红线
====
- 模块顶层 **不** import ``common.audit`` —— ``AuditWriter`` 在 :func:`get_jsonl_writer`
  内延迟导入, 与各 journal 原有的延迟导入习惯一致, 避免导入期循环依赖.
"""

from __future__ import annotations

import json
import logging
import threading
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.env_utils import env_str

logger = logging.getLogger("hx.common.journal_support")

# 本文件位于 python/common/, parents[2] = 仓库根 —— 与各 journal.py 的
# parents[2] 同值（journal.py 在 python/<pkg>/ 下，深度相同）.
_DEFAULT_LOG_ROOT = runtime_log_dir(root=Path(__file__).resolve().parents[2])

_SHARED_LOG_DIR_ENV = "MT_WEB_LOG_DIR"


def resolve_log_dir(explicit_env: str) -> str:
    """journal 落盘目录: ``explicit_env`` > ``MT_WEB_LOG_DIR`` > ``<repo>/logs``.

    Parameters
    ----------
    explicit_env : str
        模块专属环境变量名, e.g. ``"MT_ABLIVE_LOG_DIR"``.
    """
    explicit = env_str(explicit_env, "")
    if explicit:
        return explicit
    shared = env_str(_SHARED_LOG_DIR_ENV, "")
    if shared:
        return shared
    return str(_DEFAULT_LOG_ROOT)


# ──────────────────────────────────────────────────────────────────────────────
# AuditWriter 多单例（按 cache_key 区分; 各 journal 写不同文件）
# ──────────────────────────────────────────────────────────────────────────────

_writers_lock = threading.Lock()
_writers: dict[str, Any] = {}


def get_jsonl_writer(
    *,
    cache_key: str,
    log_dir: str,
    log_name: str,
    max_bytes: int = 50 * 1024 * 1024,
    backup_count: int = 30,
    retention_days: int = 365,
    check_every: int | None = None,
) -> Any:
    """按 ``cache_key`` 缓存的 :class:`common.audit.AuditWriter` 单例（双检锁）.

    **落盘防篡改口径（唯一权威说明；三域 docstring 一律指针至此，2026-09-30
    #6799 独立复核收口）**：本函数供给的 writer 被 ab_live / shadow /
    counterfactual 三域共用，三域都只调 :meth:`AuditWriter.write_jsonl`，而
    ``write_jsonl`` **不调** ``_sign_line`` ⇒ JSONL **行内没有 HMAC 签名**（行内
    签名只有 ``AuditWriter.write()`` 路径有，``ai_decision.jsonl`` 属该路径）。
    防篡改能力来自 ``write_jsonl`` 末尾的 ``_append_hash_chain`` —— 写进**独立
    sidecar 哈希链**（``common.security_hardening.AuditHashChain``：SHA-256
    canonical JSON + ``prev_hash`` 链接，可离线 ``verify()``），**无密钥、非
    HMAC、不在本 JSONL 文件内**。故早先「复用 AuditWriter 的 HMAC 链、与
    ``ai_decision.jsonl`` 同源、离线核验工具可统一校验」的宣称与实现不符，
    已勘误（原分散在 4 处，现收敛为本段单源）。

    ``check_every`` 为 ``None`` 时不传该参数, 走 ``AuditWriter`` 自身默认值.
    """
    w = _writers.get(cache_key)
    if w is not None:
        return w
    with _writers_lock:
        w = _writers.get(cache_key)
        if w is not None:
            return w
        from my_trader_pkg.common.audit import AuditWriter

        kwargs: dict[str, Any] = {
            "log_dir": log_dir,
            "log_name": log_name,
            "max_bytes": max_bytes,
            "backup_count": backup_count,
            "retention_days": retention_days,
        }
        if check_every is not None:
            kwargs["check_every"] = check_every
        w = AuditWriter(**kwargs)
        _writers[cache_key] = w
        return w


def reset_jsonl_writer(cache_key: str) -> None:
    """测试辅助 — 清掉指定 ``cache_key`` 的 writer 单例."""
    with _writers_lock:
        _writers.pop(cache_key, None)


# ──────────────────────────────────────────────────────────────────────────────
# ISO 时间窗统一比较 (C8-14, 2026-09-30)
# ──────────────────────────────────────────────────────────────────────────────


def _iso_pair(a: Any, b: Any) -> tuple[datetime, datetime] | None:
    """两侧均为可解析 ISO8601 字符串时返回统一 UTC datetime 对.

    naive 视作 UTC; 任一侧不是字符串或解析失败 → 返回 ``None``
    (调用方回退原字典序/数值比较, 保既有行为)。
    """
    if not (isinstance(a, str) and isinstance(b, str)):
        return None
    pair: tuple[datetime, datetime] | None = None
    try:
        da = datetime.fromisoformat(a.replace("Z", "+00:00"))
        db = datetime.fromisoformat(b.replace("Z", "+00:00"))
    except ValueError:
        # 回退不留死角但也不刷屏：本函数在 JSONL 逐条时间窗过滤上高频调用，
        # 故记 debug 级（warning 会淹没日志）。调用方据 None 走原字典序/数值
        # 比较，保既有行为。独立审计 2026-09-30（#6799 复核）：原写法是
        # ``except ValueError: return None`` —— 命中 code_debt_fail_open_returns
        # 的「except 内返回空值字面量」判据（本文件额度 0），且回退完全无痕。
        logger.debug("ISO8601 解析失败, 回退原比较口径: a=%r b=%r", a, b)
    else:
        if da.tzinfo is None:
            da = da.replace(tzinfo=UTC)
        if db.tzinfo is None:
            db = db.replace(tzinfo=UTC)
        pair = (da, db)
    return pair


def ts_lt(a: Any, b: Any) -> bool:
    """时间戳 ``a < b``: 双侧 ISO 字符串按解析后时刻比较, 否则回退原比较."""
    pair = _iso_pair(a, b)
    if pair is not None:
        return pair[0] < pair[1]
    return a < b


def ts_gt(a: Any, b: Any) -> bool:
    """时间戳 ``a > b``: 双侧 ISO 字符串按解析后时刻比较, 否则回退原比较."""
    pair = _iso_pair(a, b)
    if pair is not None:
        return pair[0] > pair[1]
    return a > b


def ts_ge(a: Any, b: Any) -> bool:
    """时间戳 ``a >= b``: 双侧 ISO 字符串按解析后时刻比较, 否则回退原比较."""
    pair = _iso_pair(a, b)
    if pair is not None:
        return pair[0] >= pair[1]
    return a >= b


# ──────────────────────────────────────────────────────────────────────────────
# JSONL 流式读取
# ──────────────────────────────────────────────────────────────────────────────


def iter_jsonl_records(
    path: str | Path,
    *,
    since_ts: Any = None,
    until_ts: Any = None,
    kinds: Iterable[str] | None = None,
    log_label: str = "journal",
) -> Iterable[dict[str, Any]]:
    """流式读 JSONL, 坏行记 warning 跳过（不抛, 与 audit 同模式）.

    Parameters
    ----------
    since_ts / until_ts
        与记录里的 ``ts`` 字段做 ``ts < since_ts`` / ``ts >= until_ts`` 比较
        (含首不含尾)。``ts`` 可为 float（epoch）或 ISO str。C8-14 (2026-09-30):
        双侧均为可解析 ISO8601 字符串时按解析后的**时刻**比较（aware/naive
        混比按 UTC 规整）—— 字典序对跨偏移写法（``+00:00`` vs ``Z`` vs
        ``-05:00``）会错杀/误放; 任一侧解析失败则回退原字典序比较（保行为）。
        ``ts`` 字段缺失的记录不参与窗口过滤（保留）。
    kinds
        非空时按 ``record["kind"]`` 过滤。
    log_label
        坏行 warning 的来源标签。
    """
    p = Path(path)
    if not p.exists():
        return
    kind_set = set(kinds) if kinds else None
    with p.open("r", encoding="utf-8", errors="replace") as fh:
        for ln, line in enumerate(fh, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                logger.warning("%s 行解析失败: %s:%d", log_label, path, ln)
                continue
            if kind_set is not None and rec.get("kind") not in kind_set:
                continue
            ts = rec.get("ts")
            if ts is not None:
                if since_ts is not None and ts_lt(ts, since_ts):
                    continue
                if until_ts is not None and ts_ge(ts, until_ts):
                    continue
            yield rec


__all__ = [
    "get_jsonl_writer",
    "iter_jsonl_records",
    "reset_jsonl_writer",
    "resolve_log_dir",
    "ts_ge",
    "ts_gt",
    "ts_lt",
]
