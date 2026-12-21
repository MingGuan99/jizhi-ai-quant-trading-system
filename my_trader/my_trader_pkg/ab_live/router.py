"""ABRouter — 灰度分流核心 (Phase 4 S4.2, 2026-05-15).

设计要点
========
- **确定性 sticky 路由**: 同 ``(experiment_id, key)`` 总落到同 variant.
  实现 = ``int(sha256(experiment_id||"|"||key).hexdigest()[:8], 16) % 100``,
  与 ``traffic_pct`` 比较 (bucket < pct → candidate, else champion).
- **非 sticky 路由**: ``key=""`` 或 ``experiment.sticky=False`` 时, 用
  ``random.SystemRandom().randint(0, 99)`` 替代 hash, 每次独立掷骰.
- **全局 disable**: ``MT_ABLIVE_ENABLED=0`` → 路由强制 champion + ``forced_reason``.
- **故障容忍**: registry 异常 / 实验不存在 → champion + warning, 主路径不抛.
- **两阶段日志**: 路由立即写 decision, ``record_outcome`` 单独写 outcome.

红线 (R1)
=========
- 路由本身不调用任何下单 / 风控逻辑, 只返回 variant 字符串. 调用方负责按
  variant 分发. 这把 "灰度策略" 与 "执行策略" 解耦, 灰度逻辑出问题不影响
  现网下单语义.
"""

from __future__ import annotations

import hashlib
import logging
import random
import threading
import time
from typing import Any

from .journal import ABJournal
from .registry import ABExperimentRegistry, get_default_registry
from .types import (
    VARIANT_CANDIDATE,
    VARIANT_CHAMPION,
    ABDecision,
    ABExperiment,
    ABOutcome,
    ABVariant,
    new_decision_id,
)

logger = logging.getLogger("hx.ab_live.router")


# ──────────────────────────────────────────────────────────────────────────────
# Env helpers
# ──────────────────────────────────────────────────────────────────────────────


def _ablive_enabled() -> bool:
    try:
        from my_trader_pkg.env_utils import env_bool

        return env_bool("MT_ABLIVE_ENABLED", False)
    except Exception:
        return False


# ──────────────────────────────────────────────────────────────────────────────
# Hashing
# ──────────────────────────────────────────────────────────────────────────────


def hash_bucket(experiment_id: str, key: str) -> int:
    """返回 [0, 100) 的整数桶, 确定性, 与 traffic_pct 比较.

    Implementation detail: 取 sha256 前 8 hex (32 bit) 再取模, 偏差可忽略.
    """
    h = hashlib.sha256(f"{experiment_id}|{key}".encode()).hexdigest()
    return int(h[:8], 16) % 100


# ──────────────────────────────────────────────────────────────────────────────
# Router
# ──────────────────────────────────────────────────────────────────────────────


class ABRouter:
    """实时路由器. 一个进程通常只需要一个共享实例 (走 ``get_default_router``).

    Parameters
    ----------
    registry : ABExperimentRegistry
        实验配置源.
    journal : ABJournal
        决策与回报落盘目标; ``None`` → 非持久 in-memory journal (测试用).
    enable_override : bool | None
        ``None`` (默认) 读 ``MT_ABLIVE_ENABLED``; 显式 ``True/False`` 覆盖.
    rng : random.Random | None
        非 sticky 路径 RNG; 测试可注入确定性 seed.
    """

    def __init__(
        self,
        *,
        registry: ABExperimentRegistry,
        journal: ABJournal | None = None,
        enable_override: bool | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self._registry = registry
        self._journal = journal if journal is not None else ABJournal(persistent=False)
        self._enable_override = enable_override
        self._rng = rng if rng is not None else random.SystemRandom()
        self._lock = threading.Lock()
        # ``decision_id -> ABDecision`` 缓存, 供 record_outcome 校验 (TTL 由
        # journal in_memory_limit 决定, 不再单独管理).
        self._recent_decisions: dict[str, ABDecision] = {}

    # ──────────────────────────────────────────────────────────────
    # 状态属性
    # ──────────────────────────────────────────────────────────────

    @property
    def journal(self) -> ABJournal:
        return self._journal

    @property
    def enabled(self) -> bool:
        if self._enable_override is not None:
            return self._enable_override
        return _ablive_enabled()

    # ──────────────────────────────────────────────────────────────
    # 路由
    # ──────────────────────────────────────────────────────────────

    def route(
        self,
        experiment_id: str,
        *,
        key: str = "",
        decision_id: str | None = None,
        tag: str = "",
    ) -> ABDecision:
        """对单个调用作出 variant 分配.

        Returns
        -------
        ABDecision
            ``.variant`` 是 ``"champion"`` 或 ``"candidate"``, 调用方据此分发.
            ``.decision_id`` 后续 ``record_outcome`` 用.
        """
        variant, forced_reason, exp = self._decide(experiment_id, key)
        dec = ABDecision(
            decision_id=decision_id or new_decision_id(),
            experiment_id=experiment_id,
            variant=variant,
            key=str(key or ""),
            ts=time.time(),
            traffic_pct_at_decision=exp.traffic_pct if exp else 0,
            status_at_decision=exp.status if exp else "draft",
            forced_reason=forced_reason,
            tag=tag,
        )
        with self._lock:
            self._recent_decisions[dec.decision_id] = dec
            if len(self._recent_decisions) > 10_000:
                # 简易 LRU: 砍掉最早 10%
                drop = max(1, len(self._recent_decisions) // 10)
                for k in list(self._recent_decisions.keys())[:drop]:
                    self._recent_decisions.pop(k, None)
        self._journal.append_decision(dec)
        return dec

    def _decide(
        self,
        experiment_id: str,
        key: str,
    ) -> tuple[ABVariant, str, ABExperiment | None]:
        """计算 variant + 强制原因 + 解析到的 experiment (用于审计).

        返回 ``(variant, forced_reason, experiment)``:
        - 全局 disabled → champion, reason="global_disabled"
        - registry 异常 → champion, reason="registry_error"
        - experiment 不存在 → champion, reason="experiment_not_found"
        - status=draft → champion, reason="status_draft"
        - status=paused → champion, reason="status_paused"
        - status=archived → champion, reason="status_archived"
        - status=completed → ``final_variant``, reason="status_completed"
        - status=active → 按 traffic_pct 分桶
        """
        if not self.enabled:
            return VARIANT_CHAMPION, "global_disabled", None
        try:
            exp = self._registry.get(experiment_id)
        except Exception:
            logger.exception("ABRouter.registry.get 异常 experiment_id=%s", experiment_id)
            return VARIANT_CHAMPION, "registry_error", None
        if exp is None:
            return VARIANT_CHAMPION, "experiment_not_found", None
        if exp.status == "draft":
            return VARIANT_CHAMPION, "status_draft", exp
        if exp.status == "paused":
            return VARIANT_CHAMPION, "status_paused", exp
        if exp.status == "archived":
            return VARIANT_CHAMPION, "status_archived", exp
        if exp.status == "completed":
            return exp.final_variant, "status_completed", exp
        # active
        if exp.traffic_pct <= 0:
            return VARIANT_CHAMPION, "", exp
        if exp.traffic_pct >= 100:
            return VARIANT_CANDIDATE, "", exp
        # 1..99: 分桶
        bucket = hash_bucket(experiment_id, key) if exp.sticky and key else self._rng.randint(0, 99)
        variant = VARIANT_CANDIDATE if bucket < exp.traffic_pct else VARIANT_CHAMPION
        return variant, "", exp

    # ──────────────────────────────────────────────────────────────
    # 回报
    # ──────────────────────────────────────────────────────────────

    def record_outcome(
        self,
        decision_id: str,
        *,
        success: bool,
        pnl: float | None = None,
        latency_ms: float | None = None,
        error: str | None = None,
        pnl_basis: str | None = None,
        risk_flagged: bool = False,
        extra: dict[str, Any] | None = None,
    ) -> ABOutcome:
        """记一次决策的回报. 永不抛 (异常吞掉转 logger).

        即使原 decision 已被 LRU 淘汰, 仍会落一条 outcome (聚合时按 decision_id
        join 即可).

        C3-C03 (2026-09-30 钱侧收口): ``pnl_basis`` / ``risk_flagged`` 透传到
        :class:`ABOutcome` 同名字段 (types.py 已有字段但本 API 原先不透传,
        注释自认「生产者接线登记 T-OBSERVE」) —— 消费方 (report_format.format_markdown
        口径闸) 依赖 pnl_basis 判断跨臂 pnl 差值可比性。
        """
        outcome = ABOutcome(
            decision_id=str(decision_id),
            ts=time.time(),
            success=bool(success),
            pnl=pnl,
            latency_ms=latency_ms,
            error=error,
            pnl_basis=pnl_basis,
            risk_flagged=risk_flagged,
            extra=dict(extra or {}),
        )
        try:
            self._journal.append_outcome(outcome)
        except Exception:
            logger.exception("ABRouter.record_outcome 失败 decision_id=%s", decision_id)
        return outcome

    # ──────────────────────────────────────────────────────────────
    # 查询
    # ──────────────────────────────────────────────────────────────

    def lookup_decision(self, decision_id: str) -> ABDecision | None:
        """从内存最近窗口取 decision; 用于 outcome 写入前 sanity check."""
        with self._lock:
            return self._recent_decisions.get(decision_id)


# ──────────────────────────────────────────────────────────────────────────────
# 进程级默认 router
# ──────────────────────────────────────────────────────────────────────────────


_default: ABRouter | None = None
_default_lock = threading.Lock()


def get_default_router() -> ABRouter:
    """共享单例 router. AI Service / Trader Agent / web_monitor 复用."""
    global _default
    if _default is not None:
        return _default
    with _default_lock:
        if _default is None:
            _default = ABRouter(registry=get_default_registry())
        return _default


def reset_default_router() -> None:
    """测试辅助."""
    global _default
    with _default_lock:
        _default = None


__all__ = [
    "ABRouter",
    "get_default_router",
    "hash_bucket",
    "reset_default_router",
]
