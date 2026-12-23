"""打板（lu）池的注册行定义（自 ``pools_ui_registry`` 拆出，2026-12-20）。

``pools_ui_registry`` 已达大文件阈值；打板泳道五个池的注册行（SPEC 20261218 §4.1、§12-P1）
放在这里，注册表按 ``_spec(*row, source_kind="lu")`` 展开，``PoolSpec`` 仍只在注册表构造。
研究域只读、全部不可部署；P1 只有三个初筛池产出日文件，首板深度池 / 核心池随 P2 / P3 建，
未建前读不到文件即诚实空集。本模块只放字面量，不导入泳道包与注册表（无循环依赖）。
"""

from __future__ import annotations

from typing import Final

#: ``(pool_id, lane, family, layer, label, sla, upstream, consumers)``，顺序即页面顺序。
LU_POOL_ROWS: Final[
    tuple[tuple[str, str, str, str, str, None, tuple[str, ...], tuple[str, ...]], ...]
] = (
    (
        "lu.b1.scan",
        "lu",
        "lu",
        "b1_scan",
        "打板·首板初筛 (研究)",
        None,
        ("universe_snapshots",),
        ("lu.b1.watch",),
    ),
    (
        "lu.b1.watch",
        "lu",
        "lu",
        "b1_watch",
        "打板·首板深度池 (研究, P2 建)",
        None,
        ("lu.b1.scan",),
        ("lu.b1.core",),
    ),
    (
        "lu.b1.core",
        "lu",
        "lu",
        "b1_core",
        "打板·首板核心池 (研究, P3 建)",
        None,
        ("lu.b1.watch",),
        (),
    ),
    (
        "lu.b2.scan",
        "lu",
        "lu",
        "b2_scan",
        "打板·二板初筛 (研究)",
        None,
        ("universe_snapshots",),
        (),
    ),
    (
        "lu.b3.scan",
        "lu",
        "lu",
        "b3_scan",
        "打板·三板初筛 (研究)",
        None,
        ("universe_snapshots",),
        (),
    ),
)

__all__ = ["LU_POOL_ROWS"]
