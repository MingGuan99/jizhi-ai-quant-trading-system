"""Lakehouse — 分析查询面底座 (Phase 2 S2.2, 2026-05-15; 湖仓重设计 A2 改造).

模块组织
========
- ``iceberg_schemas``  : 4 张表的 Iceberg Schema (quotes/bars_1m/orders/positions)
- ``iceberg_catalog``  : 本地 SqlCatalog (SQLite 元数据 + 本地 fs 仓库) 工厂
- ``duckdb_reader``    : pyiceberg / 挂载层 → Arrow → DuckDB 查询入口
- ``source_registry``  : (湖仓重设计 A1) 四类存储统一逻辑表注册表 + 惰性挂载
- ``batch_writer``     : Iceberg 目标表的显式批写入与回填入口

红线
====
- **R1 HFT 延迟**: 整个 lakehouse 不在 HFT engine 进程内执行；批写入由独立
  作业负责，失败模式与 HFT 完全解耦。
- **R3 双通道无感**: 表 schema 不带 channel 名;``via_channel`` 作为普通
  列存储, 不影响 partition 选择。

惰性导入（湖仓重设计 A2, 2026-10-02）
====================================
本包入口改用 PEP 562 模块级 ``__getattr__``：旧版顶层 eager import 全部
子模块, 缺 pyiceberg（发行外环境 / 最小 dev）会让
``import my_trader_pkg.lakehouse`` 直接 ImportError ⇒ 6 端点整体 503,
hive/sqlite 源一并陪葬（湖仓重设计 SPEC 盲审 P2-11）。改 lazy 后包入口
永远可 import, 依赖缺失只在首次访问对应符号时暴露 —— 与 A1 已落地的
``source_registry``「按源降级」配合, 「缺 pyiceberg 时 hive/sqlite 仍可查」
才在包入口这层成立（钉子 ``test_a1_registry_mounts_hive_and_sqlite_without_pyiceberg``）。
``__all__`` 与既有 26 个符号逐字不变, ``from my_trader_pkg.lakehouse import X``
的消费形态不变。

使用
====
::

    from my_trader_pkg.lakehouse import get_catalog, ICEBERG_SCHEMAS
    cat = get_catalog()
    cat.create_namespace("hx")
    for name, schema in ICEBERG_SCHEMAS.items():
        cat.create_table(f"hx.{name}", schema=schema)
"""

from __future__ import annotations

from typing import Any

# 惰性符号表：导出名 → 定义所在子模块。新增子模块时在此登记即可，
# 禁止回退成顶层 from-import（会恢复「缺一依赖整包不可 import」的旧缺陷）。
_LAZY_ATTRS: dict[str, str] = {
    # reader
    "DuckDBReader": "my_trader_pkg.lakehouse.duckdb_reader",
    "reader": "my_trader_pkg.lakehouse.duckdb_reader",
    # feature server (S2.3 PR-A)
    "Entity": "my_trader_pkg.lakehouse.feature_server",
    "FeatureStore": "my_trader_pkg.lakehouse.feature_server",
    "FeatureView": "my_trader_pkg.lakehouse.feature_server",
    "Field": "my_trader_pkg.lakehouse.feature_server",
    "InMemoryOnlineStore": "my_trader_pkg.lakehouse.feature_server",
    "OnlineStore": "my_trader_pkg.lakehouse.feature_server",
    # standard feature views (S2.3 PR-B)
    "BAR_1M_FEATURES": "my_trader_pkg.lakehouse.feature_views",
    "FACTOR_ENTITY": "my_trader_pkg.lakehouse.feature_views",
    "FACTOR_SIGNAL_FEATURES": "my_trader_pkg.lakehouse.feature_views",
    "INSTRUMENT_ENTITY": "my_trader_pkg.lakehouse.feature_views",
    "POSITION_FEATURES": "my_trader_pkg.lakehouse.feature_views",
    "QUOTE_FEATURES": "my_trader_pkg.lakehouse.feature_views",
    "STANDARD_FEATURE_VIEWS": "my_trader_pkg.lakehouse.feature_views",
    "register_standard_views": "my_trader_pkg.lakehouse.feature_views",
    # catalog
    "IcebergCatalogConfig": "my_trader_pkg.lakehouse.iceberg_catalog",
    "bootstrap_tables": "my_trader_pkg.lakehouse.iceberg_catalog",
    "get_catalog": "my_trader_pkg.lakehouse.iceberg_catalog",
    "reset_catalog_singleton": "my_trader_pkg.lakehouse.iceberg_catalog",
    # schemas
    "BARS_1M_SCHEMA": "my_trader_pkg.lakehouse.iceberg_schemas",
    "ICEBERG_SCHEMAS": "my_trader_pkg.lakehouse.iceberg_schemas",
    "ICEBERG_TOPIC_TO_TABLE": "my_trader_pkg.lakehouse.iceberg_schemas",
    "ORDERS_SCHEMA": "my_trader_pkg.lakehouse.iceberg_schemas",
    "POSITIONS_SCHEMA": "my_trader_pkg.lakehouse.iceberg_schemas",
    "QUOTES_SCHEMA": "my_trader_pkg.lakehouse.iceberg_schemas",
    "iceberg_to_arrow_schema": "my_trader_pkg.lakehouse.iceberg_schemas",
    # mmap online store (共享服务器场景)
    "MMapOnlineStore": "my_trader_pkg.lakehouse.online_store_mmap",
    "default_base_dir": "my_trader_pkg.lakehouse.online_store_mmap",
}


def __getattr__(name: str) -> Any:
    module_path = _LAZY_ATTRS.get(name)
    if module_path is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    import importlib

    value = getattr(importlib.import_module(module_path), name)
    # 缓存进模块全局：后续访问零开销, 且 monkeypatch.setattr(包, 名, ...) 的
    # 既有测试形态不受影响（覆盖的是缓存值, 不再走 __getattr__）。
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(__all__)


__all__ = [
    "BARS_1M_SCHEMA",
    "BAR_1M_FEATURES",
    # factor signal writer (S2.3 PR-C)
    "FACTOR_ENTITY",
    "FACTOR_SIGNAL_FEATURES",
    # schemas
    "ICEBERG_SCHEMAS",
    "ICEBERG_TOPIC_TO_TABLE",
    # standard feature views (S2.3 PR-B)
    "INSTRUMENT_ENTITY",
    "ORDERS_SCHEMA",
    "POSITIONS_SCHEMA",
    "POSITION_FEATURES",
    "QUOTES_SCHEMA",
    "QUOTE_FEATURES",
    "STANDARD_FEATURE_VIEWS",
    # reader
    "DuckDBReader",
    # feature server (S2.3 PR-A)
    "Entity",
    "FeatureStore",
    "FeatureView",
    "Field",
    # catalog
    "IcebergCatalogConfig",
    "InMemoryOnlineStore",
    # mmap online store (共享服务器场景)
    "MMapOnlineStore",
    "OnlineStore",
    "bootstrap_tables",
    "default_base_dir",
    "get_catalog",
    "iceberg_to_arrow_schema",
    "reader",
    "register_standard_views",
    "reset_catalog_singleton",
]
