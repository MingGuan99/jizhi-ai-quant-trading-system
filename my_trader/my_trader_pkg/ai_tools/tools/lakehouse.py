"""Lakehouse 只读 AI 工具 (生产最小消费, 2026-07-13; 湖仓重设计 A2 换芯).

不进 HFT; 仅健康探测 + 表白名单 preview. 任意 SQL 仍走 web admin 路由.

A2 换芯 (2026-10-02, 湖仓分析面重设计 SPEC §4):
- 白名单从硬编码 5 张 Iceberg 表扩为 ``source_registry`` 注册表**运行时**
  清单（hive ``quotes`` / ``iceberg_*`` / ``intel_*`` / ``state_*``）;
- preview 经挂载层流式挂载（每查询重建 reader, 不再整表物化）;
- hive 源（``quotes``, 录制权威）必须带 ``date_start``/``date_end`` 裁剪窗口
  （LH-010: 无裁剪全表扫在 10⁹ 行量级会打挂数据面, 诚实拒绝）。
"""

from __future__ import annotations

import contextlib
import logging
import re
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.lakehouse")

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _registry_tables() -> frozenset[str]:
    """白名单 = 挂载层注册表运行时清单（数据源不存在时为空集, 不猜）。"""
    try:
        from my_trader_pkg.lakehouse import source_registry

        return frozenset(source_registry.specs().keys())
    except Exception as exc:
        logger.warning("source_registry 枚举失败: %s", exc)
        return frozenset()


def _registry_namespace(source_registry: Any) -> str:
    """读取注册表共享的 Iceberg namespace，供 AI 健康响应保持一致。"""
    try:
        value = source_registry.namespace()
    except Exception as exc:
        logger.warning("source_registry namespace 读取失败，回退 hx: %s", exc)
        value = "hx"
    return str(value or "hx")


def _hive_guard(
    table: str, date_start: str | None, date_end: str | None
) -> tuple[str, str] | None | dict[str, Any]:
    """hive 源的裁剪窗口校验; 返回 date_range 元组, 非 hive 返回 None, 拒绝时返回 err。"""
    from my_trader_pkg.lakehouse import source_registry

    spec = source_registry.specs().get(table)
    if spec is None or spec.kind != "hive":
        return None
    if not date_start or not date_end:
        return _err(
            "hive_requires_date_range: quotes 是录制权威 hive 源, "
            "preview 须同时给 date_start 与 date_end (YYYY-MM-DD)"
        )
    if not (_ISO_DATE_RE.match(date_start) and _ISO_DATE_RE.match(date_end)):
        return _err("invalid_date_range: 需 YYYY-MM-DD 形态")
    if date_start > date_end:
        return _err("invalid_date_range: date_start > date_end")
    return (date_start, date_end)


async def _lakehouse_health(**_: Any) -> dict[str, Any]:
    try:
        from my_trader_pkg.lakehouse import source_registry
    except ImportError as exc:
        return _err(f"lakehouse_unavailable: {exc}")
    try:
        specs = source_registry.specs()
        errors = source_registry.source_errors()
        kinds = {s.kind for s in specs.values()}
        sources = {
            # 内部异常原文不回传客户端(只进日志, 同 router 的 K1-013 口径)
            kind: ("ok" if kind in kinds else ("unavailable" if kind in errors else "not_mounted"))
            for kind in ("hive", "iceberg", "sqlite")
        }
        return _ok(
            catalog_ok="iceberg" in kinds,
            namespaces=[_registry_namespace(source_registry)],
            tables=sorted(specs.keys()),
            sources=sources,
            backend="source_registry",
        )
    except Exception as e:
        logger.exception("lakehouse_health 失败")
        return _err(str(e), catalog_ok=False)


async def _lakehouse_preview(
    *,
    table: str = "iceberg_bars_1m",
    limit: int = 20,
    date_start: str | None = None,
    date_end: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    table = str(table or "").strip()
    allowed = _registry_tables()
    if table not in allowed:
        return _err(
            f"table_not_allowed: 表不在挂载层白名单内 (运行时共 {len(allowed)} 张, "
            "清单见 lakehouse_health)"
        )
    limit = max(1, min(int(limit or 20), 200))
    date_range = _hive_guard(table, date_start, date_end)
    if isinstance(date_range, dict):  # 拒绝形态（err payload）
        return date_range
    try:
        import duckdb

        from my_trader_pkg.lakehouse import source_registry
        from my_trader_pkg.lakehouse.duckdb_reader import query_arrow_limited_rows
        from my_trader_pkg.lakehouse.source_registry import MountRequest
    except ImportError as exc:
        return _err(f"lakehouse_unavailable: {exc}")
    con = None
    try:
        con = duckdb.connect(
            ":memory:", config={"enable_external_access": False, "memory_limit": "512MB"}
        )
        req = (
            MountRequest(table=table, date_range=date_range)
            if date_range
            else MountRequest(table=table)
        )
        result = source_registry.mount(con, [req])
        if table not in result.mounted:
            return _err(f"source_unavailable: {table}")
        has_ts = "frame_ts" in source_registry.columns_of(table)
        # table 来自白名单校验后的注册表键（标识符不做参数化是 view 名语法约束）
        if has_ts:
            sql = f'SELECT * FROM "{table}" ORDER BY frame_ts DESC LIMIT {limit}'  # nosec B608
        else:
            sql = f'SELECT * FROM "{table}" LIMIT {limit}'  # nosec B608
        arrow_tbl, _trunc = query_arrow_limited_rows(con, sql, limit)
        rows = arrow_tbl.to_pylist() if hasattr(arrow_tbl, "to_pylist") else []
        return _ok(table=table, limit=limit, rows=rows)
    except Exception as e:
        logger.exception("lakehouse_preview 失败")
        return _err(str(e))
    finally:
        if con is not None:
            with contextlib.suppress(Exception):  # pragma: no cover - 关连接失败不影响返回
                con.close()


def register_all(dispatcher: Any = None) -> None:
    registry = get_tool_registry()
    registry.register(
        ToolSchema(
            name="lakehouse_health",
            description=(
                "探测 lakehouse 挂载源可达性 (只读: hive/iceberg/sqlite 逐源, "
                "不建 namespace/表). 运行时表清单见返回的 tables."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "catalog_ok": p("boolean"),
                    "namespaces": p("array"),
                    "tables": p("array"),
                    "sources": p("object"),
                    "backend": p("string"),
                },
            },
            category="ops",
            latency_class="ai_decision",
            side_effect="read",
            rbac_scope=["admin", "agent", "trader"],
            tags=["lakehouse", "健康检查"],
            rate_limit="6/min",  # G-027: 全 G 组唯一缺限速的注册点补上
        ),
        handler=_lakehouse_health,
    )
    registry.register(
        ToolSchema(
            name="lakehouse_preview",
            description=(
                "预览 lakehouse 白名单表最近 N 行 (只读; 禁止任意 SQL). "
                "白名单 = 挂载层注册表运行时清单 (iceberg_*/intel_*/state_*/quotes); "
                "hive 源 quotes 须同时给 date_start 与 date_end (YYYY-MM-DD)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "table": p(
                        "string",
                        "挂载层白名单表名（清单见 lakehouse_health）",
                        default="iceberg_bars_1m",
                    ),
                    "limit": p("integer", "行数上限 ≤200", minimum=1, maximum=200, default=20),
                    "date_start": p("string", "hive 裁剪窗口起 (YYYY-MM-DD, quotes 必填)"),
                    "date_end": p("string", "hive 裁剪窗口止 (YYYY-MM-DD, quotes 必填)"),
                },
                "required": [],
            },
            returns={"type": "object", "properties": {"success": p("boolean"), "rows": p("array")}},
            category="ops",
            latency_class="ai_decision",
            side_effect="read",
            rbac_scope=["admin", "agent"],
            tags=["lakehouse", "preview"],
            rate_limit="30/min",  # G-027: 与 health 同族补限速
        ),
        handler=_lakehouse_preview,
    )
