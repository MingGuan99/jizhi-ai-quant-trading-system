"""决策产物元信息 (Agent SPEC §13.5 R1 前置一, A5) —— 五类 payload 统一 meta.

payload["meta"] = {engine, llm_enabled, model_version, preset_version}:
- engine: "rules" | "intel.llm-batch" | "dsh-goal" (产物生成引擎)
- llm_enabled: 该产物生成时 LLM 是否实际参与 (bool; 不确定 → None=unknown)
- model_version: intel.llm 当前模型名 (rules 产物 = "n/a"; 探测失败 = "unknown")
- preset_version: dsh/intel_review/presets 全量内容哈希前 8 位 (rules = "n/a")

存量产物无 meta 字段 → 消费方按 unknown 处理 (§13.5 口径)。
"""

from __future__ import annotations

import hashlib
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.preset_paths import resolve_presets_dir

logger = logging.getLogger("hx.intel.decision_meta")

_PRESETS_DIR = resolve_presets_dir(Path(__file__))

_preset_cache: str | None = None


def preset_version() -> str:
    """preset 目录内容哈希 (运行时缓存; 目录缺失/不可读 → "unknown")."""
    global _preset_cache
    if _preset_cache is not None:
        return _preset_cache
    try:
        h = hashlib.sha256()
        for p in sorted(_PRESETS_DIR.glob("*.md")):
            h.update(p.name.encode())
            h.update(p.read_bytes())
        _preset_cache = h.hexdigest()[:8]
    except OSError as e:
        logger.debug("preset 哈希失败: %s", e)
        _preset_cache = "unknown"
    return _preset_cache


def model_version(*, used_llm: bool) -> str:
    """产物生成时的模型描述 (rules 产物 = n/a)."""
    if not used_llm:
        return "n/a"
    try:
        from my_trader_pkg.intel import llm as _llm

        return _llm.model_name(tier="flash")
    except Exception:
        return "unknown"


def decision_meta(
    *,
    engine: str,
    llm_enabled: bool | None,
) -> dict[str, Any]:
    """构造统一 meta dict (调用方注入 payload["meta"])."""
    used = bool(llm_enabled)
    return {
        "engine": engine,
        "llm_enabled": llm_enabled,
        "model_version": model_version(used_llm=used),
        "preset_version": preset_version() if used else "n/a",
    }


__all__ = ["decision_meta", "model_version", "preset_version"]
