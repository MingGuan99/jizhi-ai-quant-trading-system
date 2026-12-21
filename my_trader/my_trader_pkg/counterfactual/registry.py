"""CFScenarioRegistry — JSON-backed scenario CRUD (Phase 4 S4.3, 2026-05-15).

RD-105 收敛 (2026-09-22, 冗余消除专项 A-7): 机械 CRUD/IO 骨架 (mtime
hot-reload / 原子写 / 2026-09-16 同日双修的竞态修复注释) 已上收
``common/json_registry.JSONRegistryBase`` —— 与 ``ab_live.ABExperimentRegistry``
的 ~230 行复制粘贴孪生自此单源; 本模块保留 cf 域业务面: schema 校验
(``CFScenario.from_dict``)、env 键 ``MT_CF_REGISTRY_PATH``、``update`` 字段面
(title/baseline_state/baseline_outcome)。并发与一致性契约见基类 docstring。
"""

from __future__ import annotations

import logging
import threading
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.json_registry import JSONRegistryBase
from my_trader_pkg.env_utils import env_str

from .types import CFScenario

logger = logging.getLogger("hx.counterfactual.registry")

_VERSION = 1


def _resolve_default_path() -> Path:
    explicit = env_str("MT_CF_REGISTRY_PATH", "")
    if explicit:
        return Path(explicit)
    data_dir = env_str("MT_STRATEGY_DATA_DIR", "")
    if data_dir:
        return Path(data_dir) / "cf_scenarios.json"
    return Path(__file__).resolve().parents[2] / "data" / "cf_scenarios.json"


class CFScenarioRegistry(JSONRegistryBase[CFScenario]):
    """JSON-backed scenario 库. 与 ``ab_live.ABExperimentRegistry`` 共享
    ``common/json_registry.JSONRegistryBase`` 骨架 — mtime hot-reload,
    autosave, 故障容忍 (RD-105 收敛前为复制粘贴孪生, 同 bug 双修实证)。
    """

    _COLLECTION_KEY = "scenarios"
    _SCHEMA_VERSION = _VERSION
    _ITEM_TYPE = CFScenario

    def __init__(
        self,
        path: str | Path | None = None,
        *,
        autosave: bool = True,
    ) -> None:
        super().__init__(path, autosave=autosave, default_path=_resolve_default_path)

    # ──────────────────────────────────────────────────────────────
    # 基座钩子 (cf 域业务面)
    # ──────────────────────────────────────────────────────────────

    def _item_key(self, scenario: CFScenario) -> str:
        return scenario.scenario_id

    def _decode_item(self, raw: dict) -> CFScenario:
        return CFScenario.from_dict(raw)

    def _encode_item(self, scenario: CFScenario) -> dict:
        return scenario.to_dict()

    def _log(self) -> logging.Logger:
        # 模块全局 logger 现取 —— 保持 ``patch("...counterfactual.registry.logger")`` 目标有效
        return logger

    # ──────────────────────────────────────────────────────────────
    # cf 域业务 CRUD (字段面归本域)
    # ──────────────────────────────────────────────────────────────

    def update(
        self,
        scenario_id: str,
        *,
        title: str | None = None,
        description: str | None = None,
        status: str | None = None,
        baseline_state: dict[str, Any] | None = None,
        baseline_outcome: dict[str, Any] | None = None,
        metadata_patch: dict[str, Any] | None = None,
    ) -> CFScenario:
        # O-002: 写前热重载, 写盘在锁内
        self._maybe_reload()
        with self._lock:
            existing = self._cache.get(scenario_id)
            if existing is None:
                raise KeyError(f"scenario 不存在: {scenario_id}")
            new_meta = dict(existing.metadata)
            if metadata_patch:
                new_meta.update(metadata_patch)
            updated = CFScenario(
                scenario_id=existing.scenario_id,
                title=title if title is not None else existing.title,
                baseline_state=baseline_state
                if baseline_state is not None
                else existing.baseline_state,
                baseline_outcome=baseline_outcome
                if baseline_outcome is not None
                else existing.baseline_outcome,
                description=description if description is not None else existing.description,
                status=status if status is not None else existing.status,  # type: ignore[arg-type]
                metadata=new_meta,
                created_at=existing.created_at,
                updated_at=time.time(),
            )
            self._cache[scenario_id] = updated
            if self._autosave:
                self._write_atomic()
        return updated

    def archive(self, scenario_id: str) -> CFScenario:
        return self.update(scenario_id, status="archived")


# ──────────────────────────────────────────────────────────────────────────────
# Default singleton
# ──────────────────────────────────────────────────────────────────────────────


_default: CFScenarioRegistry | None = None
_default_lock = threading.Lock()


def get_default_cf_registry() -> CFScenarioRegistry:
    global _default
    if _default is not None:
        return _default
    with _default_lock:
        if _default is None:
            _default = CFScenarioRegistry()
        return _default


def reset_default_cf_registry() -> None:
    global _default
    with _default_lock:
        _default = None


__all__ = [
    "CFScenarioRegistry",
    "_resolve_default_path",
    "get_default_cf_registry",
    "reset_default_cf_registry",
]
