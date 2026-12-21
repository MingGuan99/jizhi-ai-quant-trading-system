"""ABExperimentRegistry — JSON-backed 灰度实验 CRUD (Phase 4 S4.2, 2026-05-15).

存储格式
========
单一 JSON 文件 (默认 ``data/ab_experiments.json``), schema::

    {
        "version": 1,
        "experiments": {
            "<experiment_id>": { ...ABExperiment.to_dict() },
            ...
        }
    }

RD-105 收敛 (2026-09-22, 冗余消除专项 A-7): 机械 CRUD/IO 骨架 (mtime
hot-reload / 原子写 / 2026-09-16 同日双修的竞态修复注释) 已上收
``common/json_registry.JSONRegistryBase`` —— 与 ``CFScenarioRegistry`` 的
~230 行复制粘贴孪生自此单源; 本模块保留 ab 域业务面: schema 校验
(``ABExperiment.from_dict``)、env 键 ``MT_ABLIVE_REGISTRY_PATH``、``update``
字段面 (traffic/status/sticky/final_variant) 与 upsert 留痕日志。
并发与一致性契约见基类 docstring。

不在本模块范围
==============
- 实验创建权限 / RBAC — 上层 ``/api/ab/experiments`` 路由用 ``require_admin``
- 实验生命周期事件订阅 — 上层 router 用 polling 即可, MVP 不上 pub/sub
"""

from __future__ import annotations

import builtins
import logging
import os
import threading
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.json_registry import JSONRegistryBase

from .types import ABExperiment, ABExperimentStatus, ABVariant

logger = logging.getLogger("hx.ab_live.registry")


_VERSION = 1
"""schema 版本, 后续 breaking 变更 ↑."""


def _resolve_default_path() -> Path:
    """resolve registry file path.

    优先级: ``MT_ABLIVE_REGISTRY_PATH`` > ``MT_STRATEGY_DATA_DIR/ab_experiments.json`` >
    项目根 ``data/ab_experiments.json``.
    """
    explicit = os.environ.get("MT_ABLIVE_REGISTRY_PATH", "").strip()
    if explicit:
        return Path(explicit)
    data_dir = os.environ.get("MT_STRATEGY_DATA_DIR", "").strip()
    if data_dir:
        return Path(data_dir) / "ab_experiments.json"
    return Path(__file__).resolve().parents[2] / "data" / "ab_experiments.json"


class ABExperimentRegistry(JSONRegistryBase[ABExperiment]):
    """JSON-backed registry. 默认共享文件锁与进程内 mtime hot-reload.

    Parameters
    ----------
    path : str | Path, optional
        存储文件路径; ``None`` 走 ``_resolve_default_path``.
    autosave : bool
        ``True`` (默认) 时每次 mutation 自动落盘; 测试 / 批量导入可置 ``False``
        然后手动 ``flush()``.
    """

    _COLLECTION_KEY = "experiments"
    _SCHEMA_VERSION = _VERSION
    _ITEM_TYPE = ABExperiment

    def __init__(
        self,
        path: str | Path | None = None,
        *,
        autosave: bool = True,
    ) -> None:
        super().__init__(path, autosave=autosave, default_path=_resolve_default_path)

    # ──────────────────────────────────────────────────────────────
    # 基座钩子 (ab 域业务面)
    # ──────────────────────────────────────────────────────────────

    def _item_key(self, experiment: ABExperiment) -> str:
        return experiment.experiment_id

    def _decode_item(self, raw: dict) -> ABExperiment:
        return ABExperiment.from_dict(raw)

    def _encode_item(self, experiment: ABExperiment) -> dict:
        return experiment.to_dict()

    def _log(self) -> logging.Logger:
        # 模块全局 logger 现取 —— 保持 ``patch("...ab_live.registry.logger")`` 目标有效
        return logger

    def _on_upsert(self, experiment: ABExperiment) -> None:
        logger.info(
            "ABExperimentRegistry upsert experiment_id=%s status=%s traffic_pct=%d",
            experiment.experiment_id,
            experiment.status,
            experiment.traffic_pct,
        )

    # ──────────────────────────────────────────────────────────────
    # ab 域业务 CRUD (字段面归本域)
    # ──────────────────────────────────────────────────────────────

    def list_ids(self) -> builtins.list[str]:
        self._maybe_reload()
        with self._lock:
            return sorted(self._cache.keys())

    def update(
        self,
        experiment_id: str,
        *,
        traffic_pct: int | None = None,
        # 形参按 ABExperiment 字段的 Literal 类型标注 (原先过宽的 str 标注正是
        # 两处 arg-type 行内豁免的成因); 传入非法字面量由调用方 mypy 拦截。
        status: ABExperimentStatus | None = None,
        description: str | None = None,
        sticky: bool | None = None,
        final_variant: ABVariant | None = None,
        metadata_patch: dict[str, Any] | None = None,
    ) -> ABExperiment:
        """局部更新; 字段为 ``None`` 表示不改动."""
        # O-002: 写前热重载, 写盘在锁内
        self._maybe_reload()
        with self._lock:
            existing = self._cache.get(experiment_id)
            if existing is None:
                raise KeyError(f"experiment 不存在: {experiment_id}")
            new_metadata = dict(existing.metadata)
            if metadata_patch:
                new_metadata.update(metadata_patch)
            updated = ABExperiment(
                experiment_id=existing.experiment_id,
                description=description if description is not None else existing.description,
                traffic_pct=traffic_pct if traffic_pct is not None else existing.traffic_pct,
                status=status if status is not None else existing.status,
                sticky=sticky if sticky is not None else existing.sticky,
                final_variant=final_variant
                if final_variant is not None
                else existing.final_variant,
                metadata=new_metadata,
                created_at=existing.created_at,
                updated_at=time.time(),
            )
            self._cache[experiment_id] = updated
            if self._autosave:
                self._write_atomic()
        logger.info(
            "ABExperimentRegistry update experiment_id=%s status=%s traffic_pct=%d",
            updated.experiment_id,
            updated.status,
            updated.traffic_pct,
        )
        return updated

    def archive(self, experiment_id: str) -> ABExperiment:
        """语义化软删除 (status=archived). 历史决策仍可读."""
        return self.update(experiment_id, status="archived")

    def bulk_import(self, experiments: Iterable[ABExperiment]) -> int:
        """批量导入 (测试 / fixture). 不更新 ``updated_at``."""
        # O-002: 写前热重载, 写盘在锁内 (同 upsert 的陈旧覆盖防线)
        self._maybe_reload()
        count = 0
        with self._lock:
            for exp in experiments:
                self._cache[exp.experiment_id] = exp
                count += 1
            if self._autosave:
                self._write_atomic()
        return count


# ──────────────────────────────────────────────────────────────────────────────
# 进程级默认 registry (可选)
# ──────────────────────────────────────────────────────────────────────────────


_default: ABExperimentRegistry | None = None
_default_lock = threading.Lock()


def get_default_registry() -> ABExperimentRegistry:
    """进程内默认 registry 单例, AI Service / web_monitor 共用."""
    global _default
    if _default is not None:
        return _default
    with _default_lock:
        if _default is None:
            _default = ABExperimentRegistry()
        return _default


def reset_default_registry() -> None:
    """测试用. 重置默认 registry 单例."""
    global _default
    with _default_lock:
        _default = None


__all__ = [
    "ABExperimentRegistry",
    "get_default_registry",
    "reset_default_registry",
]
