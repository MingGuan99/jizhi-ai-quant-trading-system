"""DSH 研究 preset 的开发/发行路径解析。"""

from __future__ import annotations

from pathlib import Path


def resolve_presets_dir(anchor: Path) -> Path:
    """解析 ``dsh/intel_review/presets``，兼容源码树和发行树布局。

    源码树把 ``dsh`` 放在项目根；发行树保留 ``my_trader/dsh`` 在
    ``resources/app`` 下。缺失时返回首选路径，让调用方按既有降级语义处理。
    """
    resolved = anchor.resolve()
    roots = [parent for parent in resolved.parents if parent.name in {"my_trader", "app"}]
    candidates: list[Path] = []
    for root in roots:
        candidates.extend(
            [
                root / "dsh" / "intel_review" / "presets",
                root / "my_trader" / "dsh" / "intel_review" / "presets",
            ]
        )
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    return candidates[0] if candidates else resolved.parent / "dsh" / "intel_review" / "presets"


__all__ = ["resolve_presets_dir"]
