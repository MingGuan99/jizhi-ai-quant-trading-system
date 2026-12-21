"""Iceberg/Lakehouse 配置访问器 (Phase 2 S2.2 PR-A, 2026-05-15).

承载 ``lakehouse`` 模块共享的配置:
- ``lakehouse.enabled``        总开关 (默认关; writer / reader 跑前自检)
- ``lakehouse.catalog_name``   Iceberg catalog name (默认 ``hx``)
- ``lakehouse.catalog_type``   sql / rest（生产 REST 缺 endpoint 时 fail-closed）
- ``lakehouse.catalog_uri``    catalog 元数据 URI (空 → 默认 sqlite 落盘)
- ``lakehouse.warehouse``      data 仓库根路径 (空 → 默认 file://<repo>/data/lakehouse/warehouse)
- ``lakehouse.namespace``      默认 namespace (默认 ``hx``)

Schema 定义见 ``configs/schema.py``。
"""

from __future__ import annotations

from ._accessor import current_config as _get_config


class IcebergConfig:
    """Lakehouse/Iceberg 配置 (类型化便捷访问器)。"""

    @staticmethod
    def enabled() -> bool:
        return _get_config().get_bool("lakehouse.enabled", False)

    @staticmethod
    def name() -> str:
        return _get_config().get_str("lakehouse.catalog_name", "hx")

    @staticmethod
    def catalog_type() -> str:
        return _get_config().get_str("lakehouse.catalog_type", "sql")

    @staticmethod
    def catalog_uri() -> str:
        return _get_config().get_str("lakehouse.catalog_uri", "")

    @staticmethod
    def warehouse() -> str:
        return _get_config().get_str("lakehouse.warehouse", "")

    @staticmethod
    def namespace() -> str:
        return _get_config().get_str("lakehouse.namespace", "hx")


iceberg_config = IcebergConfig()
