"""诊断包采集 / 脱敏 / 打包（R9-B-4 / P1-13）。

单一实现在 :mod:`my_trader_pkg.diagnostics.collector`：运维 CLI
``scripts/collect_diagnostics.py`` 与客户面 Web 端点 ``GET /api/diagnostics/export``
都只做薄调用。任何一端都禁止另写采集 / 脱敏实现。
"""

from __future__ import annotations

from my_trader_pkg.diagnostics.collector import (
    CollectReport,
    application_root,
    build_bundle,
    is_denied,
    redact_text,
)

__all__ = [
    "CollectReport",
    "application_root",
    "build_bundle",
    "is_denied",
    "redact_text",
]
