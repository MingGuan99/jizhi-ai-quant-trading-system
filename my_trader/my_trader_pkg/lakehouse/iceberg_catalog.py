"""Iceberg Catalog 工厂 (Phase 2 S2.2 PR-A, 2026-05-15).

工厂模式
========
``get_catalog()`` 返回一个 lazy 初始化的全局 catalog 单例。底层根据配置选择
catalog 实现:

- **SqlCatalog (默认, 推荐 dev/test)** — SQLite 元数据 + 本地 fs 仓库,
  零外部服务依赖。
- **REST Catalog** (生产) — Polaris / Lakekeeper / Tabular REST 服务。
  endpoint 缺失或协议类型错误时 fail-closed，不回退到本地 SQLite。

dev / test 用法
==============
::

    from my_trader_pkg.lakehouse import get_catalog, bootstrap_tables, ICEBERG_SCHEMAS

    cat = get_catalog()          # → SqlCatalog(uri=sqlite:..., warehouse=file:...)
    bootstrap_tables(cat)        # 创建 namespace `hx` + 4 张表 (幂等)
    quotes = cat.load_table("hx.quotes")

红线对应
========
- **R1/R2**: catalog 仅供 lakehouse 模块使用, 与 HFT/Strategy/AI 进程隔离;
  failure 不阻断 HFT。
- **本地 dev 默认安全**: SQLite 元数据在 ``data/lakehouse/catalog.db``, 仓库
  在 ``data/lakehouse/warehouse/``, 全部受 chmod 0700 保护。

环境变量
========
- ``MT_LAKEHOUSE_CATALOG_URI``    catalog 数据库 URI (sqlite:///.../catalog.db)
- ``MT_LAKEHOUSE_WAREHOUSE``      data 仓库根路径 (file:///.../warehouse)
- ``MT_LAKEHOUSE_NAMESPACE``      默认 namespace (默认 ``hx``)
"""

from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.lakehouse.catalog")


# ──────────────────────────────────────────────────────────────────
# 配置 dataclass
# ──────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class IcebergCatalogConfig:
    """Iceberg catalog 配置 (从 configs 或显式注入)。"""

    name: str = "hx"
    catalog_uri: str = ""  # 空 → 自动推导为 sqlite:///<data_dir>/catalog.db
    warehouse: str = ""  # 空 → 自动推导为 file://<data_dir>/warehouse
    namespace: str = "hx"
    catalog_type: str = "sql"  # sql / rest

    @classmethod
    def from_config(cls) -> IcebergCatalogConfig:
        """从全局 configs / 环境变量构造。

        2026-10-15（P0 根因修复）：config 取到**空值**时逐字段回退到**调用时**的权威 env。

        **实测根因**（2026-10-15 15:40 窗口：`market_data_sync` child_exit_code=1、
        日线水位停在 2026-10-13、无 stage 收据）：
        ``lakehouse.catalog_uri`` / ``lakehouse.warehouse`` 是 **env-backed** 键
        （``ConfigManager`` 会解析 ``MT_LAKEHOUSE_CATALOG_URI`` / ``MT_LAKEHOUSE_WAREHOUSE``，
        二者亦在 ``state_profile.AUTHORITATIVE_ENV_KEYS`` 内），但该解析值在**首次读取时被冻结**：

        对照实验（同一解释器、同一 release，仅改顺序）::

            set env → import configs   ⇒ catalog_uri = 'sqlite:///…/catalog.db'   （正常）
            import configs → set env   ⇒ catalog_uri = ''                          （冻结！）

        即：一旦 ``configs`` 在 env 注入（``bind_runtime_state``）之前被读取过，
        后续再设 env 也读不到 → ``from_config()`` 返回空 → ``daily_history_sync.run_private_stage``
        在「盘后日线必须显式配置 hx 湖仓位置」处早退 ⇒ **不写 stage 收据、水位不推进**。

        修复：config 值为空时，用 ``env_str`` 读**调用时**的 ``os.environ``（不经冻结缓存），
        从而在上述失败顺序下也能拿到正确值（对照实验：修前 ``''`` → 修后正确值）。

        契约（既有测试 ``test_lakehouse_iceberg_catalog_killers_s1.py`` 守护）：
        - config 值**非空** ⇒ 一律取 config（行为不变）；
        - config 值**为空** ⇒ 逐个字段回退 env；
        - **读取 config 任一环节抛异常**（import 失败 / 取到的不是访问器实例 / getter 异常）
          ⇒ 整体回退 env（保留原 ``except Exception`` 的既有语义，不回退即崩）;
        - 仍为空 ⇒ 保持空（由 ``run_private_stage`` 的显式校验 fail-visible 拒绝，
          **不在此处编造默认值**）。
        """
        from my_trader_pkg.env_utils import env_str

        try:
            from my_trader_pkg.configs import iceberg_config

            # 先一次性取全（任一步抛异常 ⇒ 视为 config 不可用，整体回退 env）。
            values = (
                iceberg_config.name(),
                iceberg_config.catalog_uri(),
                iceberg_config.warehouse(),
                iceberg_config.namespace(),
                iceberg_config.catalog_type(),
            )
        except Exception:
            values = None  # configs.iceberg_config 不可用 → 全字段回退环境变量
        if values is None:
            return cls(
                name=env_str("MT_LAKEHOUSE_CATALOG_NAME", "hx"),
                catalog_uri=env_str("MT_LAKEHOUSE_CATALOG_URI", ""),
                warehouse=env_str("MT_LAKEHOUSE_WAREHOUSE", ""),
                namespace=env_str("MT_LAKEHOUSE_NAMESPACE", "hx"),
                catalog_type=env_str("MT_LAKEHOUSE_CATALOG_TYPE", "sql"),
            )

        def _prefer(config_value: str, env_key: str, default: str) -> str:
            # 空配置值才回退；非空一律以 config 为准（保留既有优先级契约）。
            return config_value or env_str(env_key, default)

        name, catalog_uri, warehouse, namespace, catalog_type = values
        return cls(
            name=_prefer(name, "MT_LAKEHOUSE_CATALOG_NAME", "hx"),
            catalog_uri=_prefer(catalog_uri, "MT_LAKEHOUSE_CATALOG_URI", ""),
            warehouse=_prefer(warehouse, "MT_LAKEHOUSE_WAREHOUSE", ""),
            namespace=_prefer(namespace, "MT_LAKEHOUSE_NAMESPACE", "hx"),
            catalog_type=_prefer(catalog_type, "MT_LAKEHOUSE_CATALOG_TYPE", "sql"),
        )

    def _default_data_dir(self) -> Path:
        return Path(__file__).resolve().parents[2] / "data" / "lakehouse"

    def resolved_catalog_uri(self) -> str:
        if self.catalog_uri:
            return self.catalog_uri
        d = self._default_data_dir()
        d.mkdir(parents=True, exist_ok=True)
        # 分隔符统一为正斜杠：Windows 下 Path 拼接会产生反斜杠，混入 sqlite URI
        # 会被 SQLAlchemy 误解析（且 POSIX 风格根路径时 3 斜杠前缀会错位）。
        # 归一后：POSIX 绝对路径 → sqlite:////repo/...（4 斜杠），Windows 盘符路径
        # → sqlite:///C:/...（3 斜杠 + 盘符），两者均为 SQLAlchemy 合法绝对路径。
        return f"sqlite:///{str(d / 'catalog.db').replace(chr(92), '/')}"

    def resolved_warehouse(self) -> str:
        if self.warehouse:
            return self.warehouse
        d = self._default_data_dir() / "warehouse"
        d.mkdir(parents=True, exist_ok=True)
        # pyiceberg 接受裸路径 (FileIO 自动判断;无 ``file://`` 前缀的 Windows
        # 路径反而更稳, 因为 ``file:///C:/...`` 在某些 fsspec 版本里被错误
        # 解析为 ``/C:/...``)。统一用 POSIX-style 绝对路径字符串。
        return str(d.resolve()).replace("\\", "/")


# ──────────────────────────────────────────────────────────────────
# Catalog 单例
# ──────────────────────────────────────────────────────────────────

_catalog_singleton: Any = None
_catalog_lock = threading.Lock()


def _build_catalog(config: IcebergCatalogConfig) -> Any:
    """根据 config 构造 catalog (按 catalog_type 分发)。"""
    if config.catalog_type == "sql":
        from pyiceberg.catalog.sql import SqlCatalog

        cat_uri = config.resolved_catalog_uri()
        warehouse = config.resolved_warehouse()
        logger.info(
            "Iceberg SqlCatalog 初始化: name=%s uri=%s warehouse=%s",
            config.name,
            cat_uri,
            warehouse,
        )
        props: dict[str, Any] = {
            "uri": cat_uri,
            "warehouse": warehouse,
        }
        # Windows: 用本仓自带的 PyArrowFileIO 子类绕过 pyiceberg 0.11.x 的
        # urlparse(C:\) 解析 bug, 让 file:///C:/... 与 C:/... 都能 work。
        # 必须全限定 my_trader_pkg 前缀: 单包根转正(#3999)后裸名 lakehouse.*
        # 无法 import, pyiceberg 加载失败即 FileIO 初始化失败(2026-08-25 L3 红).
        if os.name == "nt":
            props["py-io-impl"] = (
                "my_trader_pkg.lakehouse._windows_fileio.WindowsCompatPyArrowFileIO"
            )
        cat = SqlCatalog(config.name, **props)
        # SqlCatalog 第一次访问会自动建 table catalog/namespaces 元表
        return cat

    if config.catalog_type == "rest":
        # pyiceberg 原生 REST Catalog 适配 Polaris/Lakekeeper/Tabular。
        # 配置通过环境变量 MT_LAKEHOUSE_CATALOG_URI 传入 endpoint；
        # 缺失 endpoint 时显式失败，禁止静默退化到本地 SQLite。
        endpoint = config.catalog_uri.strip()
        if not endpoint or not endpoint.startswith(("http://", "https://")):
            raise ValueError("REST catalog requires MT_LAKEHOUSE_CATALOG_URI http(s) endpoint")
        from pyiceberg.catalog import load_catalog

        rest_props: dict[str, Any] = {"uri": endpoint}
        warehouse = config.resolved_warehouse()
        if warehouse:
            rest_props["warehouse"] = warehouse
        logger.info("Iceberg REST Catalog 初始化: name=%s uri=%s", config.name, endpoint)
        return load_catalog(config.name, type="rest", **rest_props)

    raise ValueError(f"unknown catalog_type: {config.catalog_type!r}")


def get_catalog(config: IcebergCatalogConfig | None = None) -> Any:
    """获取 lazy 单例 catalog。

    Parameters
    ----------
    config : IcebergCatalogConfig, optional
        显式注入 (测试用);默认从 ``IcebergCatalogConfig.from_config()`` 推导。
    """
    global _catalog_singleton
    if _catalog_singleton is not None and config is None:
        return _catalog_singleton
    with _catalog_lock:
        if _catalog_singleton is not None and config is None:
            return _catalog_singleton
        cfg = config or IcebergCatalogConfig.from_config()
        cat = _build_catalog(cfg)
        if config is None:
            _catalog_singleton = cat
        return cat


def reset_catalog_singleton() -> None:
    """测试辅助: 清掉单例引用。"""
    global _catalog_singleton
    with _catalog_lock:
        _catalog_singleton = None


# ──────────────────────────────────────────────────────────────────
# Bootstrap (创建 namespace + 表)
# ──────────────────────────────────────────────────────────────────


def bootstrap_tables(catalog: Any, *, namespace: str = "hx") -> dict[str, Any]:
    """幂等地创建 namespace + 4 张表 (quotes / bars_1m / orders / positions)。

    Parameters
    ----------
    catalog : pyiceberg.catalog.Catalog
        通过 ``get_catalog()`` 拿到的 catalog。
    namespace : str
        Iceberg namespace (= 类似数据库的 schema 概念)。默认 ``hx``。

    Returns
    -------
    dict[str, Table]: table_name → pyiceberg Table 对象 (已存在则 load_table)。
    """
    from my_trader_pkg.lakehouse.iceberg_schemas import ICEBERG_SCHEMAS

    # namespace 是否存在?pyiceberg 0.11 暴露 ``list_namespaces`` / ``create_namespace``。
    try:
        existing_ns = {tuple(n) for n in catalog.list_namespaces()}
    except Exception:
        existing_ns = set()
    ns_tuple = (namespace,)
    if ns_tuple not in existing_ns:
        try:
            catalog.create_namespace(namespace)
            logger.info("Iceberg namespace 已创建: %s", namespace)
        except Exception as e:
            # 并发场景: 另一个进程恰好同时建; 静默
            logger.debug("create_namespace %s: %s", namespace, e)

    tables: dict[str, Any] = {}
    for table_name, schema in ICEBERG_SCHEMAS.items():
        ident = f"{namespace}.{table_name}"
        try:
            t = catalog.load_table(ident)
            logger.debug("Iceberg 表已存在, load: %s", ident)
        except Exception:
            try:
                t = catalog.create_table(ident, schema=schema)
                logger.info("Iceberg 表已创建: %s (fields=%d)", ident, len(schema.fields))
            except Exception as e:
                logger.warning("Iceberg 表创建失败 %s: %s", ident, e)
                continue
        tables[table_name] = t
    return tables


__all__ = [
    "IcebergCatalogConfig",
    "bootstrap_tables",
    "get_catalog",
    "reset_catalog_singleton",
]
