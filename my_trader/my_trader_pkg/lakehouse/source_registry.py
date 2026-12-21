"""四类存储的**统一逻辑表注册表** + per-query 惰性挂载（SPEC §2.3 的核心自研件）。

这是本设计唯一无法靠复用消掉的抽象：hive parquet / ``intel.sqlite`` /
``hx_state*.db`` / Iceberg 表是四种异构存储，要在**同一个锁定 DuckDB 连接**里
可 join，就必须有一层「逻辑表名 → 物理定位 + 挂载方式」的单源映射。

三条设计约束（都有实测依据）：

1. **per-query 惰性挂载，不做常驻全挂**：register 进去的 reader **单次消费**
   （SPEC §1.2 实测：同一 reader 连查两次 = 1,000,000 → 0），且 ``intel.sqlite``
   有 65 张表 ⇒ 全挂既不可重查也无意义。每次查询按 ``MountRequest`` 重建。
2. **裁剪走结构化参数，不走 SQL WHERE**（盲审 P0-5）：``partitions`` / ``date_range``
   翻译成 pyarrow Expression，``row_filter`` 交给 pyiceberg。实测差异：同一 SQL 下
   ``read_parquet`` 原生裁剪读 20 万行，而「无 filter 的 scanner + SQL WHERE」扫 200 万行。
3. **不自研 SQL 解析器**：调用方（router / MCP 工具）显式声明要挂哪些表，
   省下 ~150 行解析器与其全部误判风险。

命名口径（避免歧义，且让 SQL 面自带来源信息）：

- hive 行情 → ``quotes``（**录制权威**，SPEC §2.2）
- Iceberg 表 → ``iceberg_<表名>``（如 ``iceberg_bars_1m``）——与 hive ``quotes``
  同名会撞，加前缀后来源一目了然
- ``intel.sqlite`` → ``intel_<表名>``；``hx_state*.db`` → ``state_<表名>``

id 口径（LH-006，**跨源 join 的静默空结果陷阱**）：hive 侧 ``instrument_id`` 带
venue 后缀（``600000.SH``），``intel.sqlite`` 多为裸码 ``code``（``600000``）⇒
每张表都在 ``describe()`` 里暴露 ``id_column`` 与 ``id_format``，join 前必须显式映射
（同型事故：pitfall #4183「裸码 → 白名单匹配永假、整组静默零成交」）。
"""

from __future__ import annotations

import logging
import weakref
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.lakehouse.sources import hive_source, iceberg_source, sqlite_source

logger = logging.getLogger("hx.lakehouse.source_registry")

KIND_HIVE = "hive"
KIND_ICEBERG = "iceberg"
KIND_SQLITE = "sqlite"

#: sqlite 库别名 → 解析函数名（落点解析见 ``_sqlite_dbs``）
SQLITE_DB_KEYS: tuple[str, ...] = ("intel", "state")

_ID_VENUE = "instrument_id（带 venue 后缀，如 600000.SH）"
_ID_BARE = "裸码（无 venue 后缀，如 600000）—— 与 hive 侧 join 前必须显式补后缀"
_ID_NONE = "无标的维（或标的列名不统一，join 前须逐表核）"


@dataclass(frozen=True)
class TableSpec:
    """一张逻辑表的物理定位与口径声明。"""

    name: str
    kind: str
    locator: (
        str  # hive: hive 根目录路径；iceberg: "<namespace>.<table>"；sqlite: "<db_key>.<table>"
    )
    id_column: str | None = None
    id_format: str = _ID_NONE
    note: str = ""


@dataclass(frozen=True)
class MountRequest:
    """一次查询要挂载的表 + **结构化**裁剪条件（禁传 SQL 片段）。"""

    table: str
    columns: tuple[str, ...] | None = None
    partitions: dict[str, Any] | None = None  # hive：{"symbol": [...], }
    date_range: tuple[str | None, str | None] | None = None  # hive：("2026-09-01", "2026-09-26")
    row_filter: str | None = None  # iceberg：pyiceberg 表达式字符串（服务端构造）
    snapshot_id: int | None = None  # iceberg：快照隔离读
    limit: int | None = None  # sqlite：行数上限（非谓词）


@dataclass(frozen=True)
class MountResult:
    """单次挂载的不可变结果；明确区分成功表与未知失败。"""

    mounted: tuple[str, ...]
    failures: Mapping[str, str]

    def __post_init__(self) -> None:
        object.__setattr__(self, "mounted", tuple(self.mounted))
        object.__setattr__(self, "failures", MappingProxyType(dict(self.failures)))


@dataclass
class _Runtime:
    """进程内缓存（catalog 单例 + 表清单），避免每次查询重连。**可变**（故非 frozen）。"""

    catalog: Any = None
    catalog_ok: bool = False
    specs: dict[str, TableSpec] = field(default_factory=dict)
    source_errors: dict[str, str] = field(default_factory=dict)


_STATE = _Runtime()

# 每个 DuckDB 连接当前由本注册表挂载的逻辑表。挂载层连接会在多个请求间
# 复用，但 Arrow RecordBatchReader 是单次消费；因此下一次 mount 必须先撤掉
# 上一次请求留下的 view，避免未声明的旧表仍可被 SQL 访问。
_MOUNTED_BY_CONNECTION: dict[int, tuple[weakref.ReferenceType[Any], set[str]]] = {}


def namespace() -> str:
    """返回 Iceberg 当前配置的 namespace，供各读侧入口共享。"""
    try:
        from my_trader_pkg.lakehouse.iceberg_catalog import IcebergCatalogConfig

        configured = IcebergCatalogConfig.from_config().namespace
    except Exception as exc:
        # 注册表仍可枚举 hive/sqlite；Iceberg 配置不可用时保留默认契约，
        # 同时把原因留在日志，避免健康端点因元数据读取异常整体失败。
        logger.warning("读取 Iceberg namespace 失败，回退 hx: %s", exc)
        configured = "hx"
    value = str(configured or "").strip()
    return value or "hx"


def _clear_mounts(con: Any) -> None:
    """撤销本注册表在连接上的上一批逻辑表挂载。"""
    entry = _MOUNTED_BY_CONNECTION.pop(id(con), None)
    if entry is None:
        return
    previous_con = entry[0]()
    if previous_con is None:
        return
    table_names = entry[1]
    for table_name in table_names:
        try:
            previous_con.unregister(table_name)
        except Exception:
            # 连接可能已关闭，或调用方已经主动撤销；两种情况都不应
            # 影响本次按源降级挂载。
            logger.debug("撤销旧挂载 %s 失败", table_name, exc_info=True)


def _purge_dead_mounts() -> None:
    """删除已回收连接的跟踪条目，避免临时查询连接令字典单调增长。"""
    for key, (con_ref, _) in list(_MOUNTED_BY_CONNECTION.items()):
        if con_ref() is None:
            _MOUNTED_BY_CONNECTION.pop(key, None)


def _sqlite_dbs() -> dict[str, Path]:
    """两个 sqlite 库的落点解析（**只解析存在者**，缺失不报错——分析面按源降级）。

    - ``intel``：权威 = ``intel/config.py::IntelConfig.from_env().db_path``
      （``authority_sources.md:70``：intel.sqlite 主表集权威）
    - ``state``：权威 = ``engine/persistence.py::resolved_state_db_path()``
      （A2/LH-009 起直连公开函数, 消镜像口径漂移; 旧三候选链仅作 import
      失败时的降级回退）。本层只做**只读路径解析**（不建连接、不读
      Engine 状态: ``web_monitor/AGENTS.md`` 铁律禁的是直读 Engine 单例,
      纯路径函数不在其列）。
    """
    out: dict[str, Path] = {}
    try:
        from my_trader_pkg.intel.config import IntelConfig

        candidate = Path(IntelConfig.from_env().db_path)
        if candidate.exists():
            out["intel"] = candidate
    except Exception as exc:  # 情报域不可用时分析面仍需可用，保留按源降级原因
        _STATE.source_errors["intel"] = str(exc)
        logger.info("intel.sqlite 落点不可解析，跳过该源", exc_info=True)
    try:
        try:
            from my_trader_pkg.engine.persistence import resolved_state_db_path

            cand = resolved_state_db_path()
            candidates = [cand]
        except Exception:  # 引擎模块不可用时降级回旧候选链（保可用性, 记降级原因）
            from my_trader_pkg.env_utils import env_str

            explicit = env_str("MT_STATE_DB").strip()
            candidates = [Path(explicit)] if explicit else []
            if not candidates:
                from my_trader_pkg.common.runtime_paths import runtime_data_dirs

                dirs = runtime_data_dirs()
                candidates = [dirs["data"] / "hx_state.db", Path("data") / "hx_state.db"]
        for cand in candidates:
            if cand.exists():
                out["state"] = cand
                break
    except Exception as exc:  # state 源不可解析时按源降级并保留原因
        _STATE.source_errors["state"] = str(exc)
        logger.info("hx_state.db 落点不可解析，跳过该源", exc_info=True)
    return out


def _hive_specs() -> list[TableSpec] | Unknown:
    try:
        root = hive_source.hive_root()
        present = root.exists()
    except Exception as exc:
        return Unknown(f"行情 hive 根目录不可解析: {exc}")
    if not present:
        return []
    return [
        TableSpec(
            name="quotes",
            kind=KIND_HIVE,
            locator=str(root),
            id_column="instrument_id",
            id_format=_ID_VENUE,
            note="行情录制权威（market_recorder 写，hive 分区 symbol=*/date=*）；"
            "自由 SQL 不做分区裁剪，请带 date_range/partitions",
        )
    ]


def _iceberg_specs() -> list[TableSpec] | Unknown:
    """Iceberg 表清单；缺依赖/读取失败保留Unknown，由注册表记录后按源降级。"""
    try:
        from my_trader_pkg.lakehouse.iceberg_catalog import get_catalog
    except ImportError as exc:
        return Unknown(f"pyiceberg 不可用: {exc}")
    try:
        catalog = get_catalog()
    except Exception as exc:
        return Unknown(f"Iceberg catalog 不可用: {exc}")
    _STATE.catalog = catalog
    names = iceberg_source.table_names(catalog, namespace=namespace())
    if is_unknown(names):
        return names
    _STATE.catalog_ok = True
    out: list[TableSpec] = []
    for raw in names:
        # catalog.list_tables 返回 ("hx", "quotes") 元组或 "hx.quotes" 字符串，两形态都吃
        ident = raw if isinstance(raw, str) else ".".join(str(p) for p in raw)
        short = ident.split(".")[-1]
        out.append(
            TableSpec(
                name=f"iceberg_{short}",
                kind=KIND_ICEBERG,
                locator=ident,
                id_column="instrument_id",
                id_format=_ID_VENUE,
                note="Iceberg 表（原子提交 + 快照隔离 + schema 演化由库提供）",
            )
        )
    return out


def _sqlite_specs() -> list[TableSpec]:
    out: list[TableSpec] = []
    for db_key, path in _sqlite_dbs().items():
        try:
            tables = sqlite_source.list_tables(path)
        except Exception as exc:
            _STATE.source_errors[db_key] = str(exc)
            logger.warning("SQLite源 %s 枚举失败: %s", db_key, exc)
            continue
        for table in tables:
            out.append(
                TableSpec(
                    name=f"{db_key}_{table}",
                    kind=KIND_SQLITE,
                    locator=f"{db_key}.{table}",
                    id_column="code" if db_key == "intel" else None,
                    id_format=_ID_BARE if db_key == "intel" else _ID_NONE,
                    note=f"{path.name}（只读挂载，mode=ro）",
                )
            )
    return out


def specs(*, refresh: bool = False) -> dict[str, TableSpec]:
    """全部逻辑表（四源合集）。``refresh=True`` 强制重扫（默认用进程内缓存）。"""
    if _STATE.specs and not refresh:
        return dict(_STATE.specs)
    _STATE.source_errors.clear()
    _STATE.catalog_ok = False
    merged: dict[str, TableSpec] = {}
    for kind, group in (
        (KIND_HIVE, _hive_specs()),
        (KIND_ICEBERG, _iceberg_specs()),
        (KIND_SQLITE, _sqlite_specs()),
    ):
        if is_unknown(group):
            _STATE.source_errors[kind] = group.reason
            logger.warning("分析源 %s 不可用: %s", kind, group.reason)
            continue
        for spec in group:
            merged[spec.name] = spec
    _STATE.specs = merged
    return dict(merged)


def source_errors() -> dict[str, str]:
    """最近一次发现中不可用的源及原因；空表与读取失败不混同。"""
    return dict(_STATE.source_errors)


def list_tables() -> list[dict[str, Any]]:
    """``/catalog`` 的数据面（含来源、id 口径、可用性说明）。"""
    return [
        {
            "name": s.name,
            "kind": s.kind,
            "locator": s.locator,
            "id_column": s.id_column,
            "id_format": s.id_format,
            "note": s.note,
        }
        for s in sorted(specs().values(), key=lambda x: (x.kind, x.name))
    ]


def columns_of(name: str) -> list[str]:
    """某逻辑表的列清单（hive/pyarrow schema、sqlite/PRAGMA、iceberg/schema）。"""
    spec = specs().get(name)
    if spec is None:
        raise KeyError(f"表不在注册表内: {name}")
    if spec.kind == KIND_HIVE:
        return hive_source.columns_of(Path(spec.locator))
    if spec.kind == KIND_SQLITE:
        db_key, table = spec.locator.split(".", 1)
        path = _sqlite_dbs().get(db_key)
        if path is None:
            raise FileNotFoundError(f"sqlite 库不可解析: {db_key}")
        return [c for c, _ in sqlite_source.table_columns(path, table)]
    table = _load_iceberg(spec)
    return [str(f.name) for f in table.schema().fields]


def _load_iceberg(spec: TableSpec) -> Any:
    """精确加载失败向调用者传播；mount负责按源降级，列查询不得伪装空列。"""
    catalog = _STATE.catalog
    if catalog is None:
        from my_trader_pkg.lakehouse.iceberg_catalog import get_catalog

        catalog = get_catalog()
        _STATE.catalog = catalog
    return catalog.load_table(spec.locator)


def _reader_for(spec: TableSpec, req: MountRequest) -> Any:
    if spec.kind == KIND_HIVE:
        return hive_source.open_reader(
            Path(spec.locator),
            columns=req.columns,
            partitions=req.partitions,
            date_range=req.date_range,
        )
    if spec.kind == KIND_SQLITE:
        db_key, table = spec.locator.split(".", 1)
        path = _sqlite_dbs().get(db_key)
        if path is None:
            raise FileNotFoundError(f"sqlite 库不可解析: {db_key}")
        return sqlite_source.open_reader(path, table, columns=req.columns, limit=req.limit)
    table = _load_iceberg(spec)
    return iceberg_source.open_reader(
        table,
        columns=req.columns,
        row_filter=req.row_filter,
        snapshot_id=req.snapshot_id,
    )


def mount(con: Any, requests: Iterable[MountRequest]) -> MountResult:
    """把请求的表挂进给定 DuckDB 连接，返回成功表名与失败原因的不可变结果。

    - **每次调用都重建 reader**（单次消费约束，SPEC §5.4）；
    - **每次调用先撤销上一批挂载**，保证显式挂载声明不会被连接复用污染；
    - 单个源失败**不牵连其他源**（按源降级：返回成功名单与稳定失败码，细节记 warning）；
    - 必须在 ``enable_external_access=false`` **之前**调用（register 本身不读文件，
      但锁定后再挂会更保守——实测两种顺序都可行，统一约定在锁定前挂完）。
    """
    known = specs()
    _purge_dead_mounts()
    connection_key = id(con)
    _clear_mounts(con)
    mounted: list[str] = []
    failures: dict[str, str] = {}
    for req in requests:
        spec = known.get(req.table)
        if spec is None:
            logger.warning("挂载请求的表不在注册表内: %s", req.table)
            failures[req.table] = "table_not_registered"
            continue
        try:
            reader = _reader_for(spec, req)
            # S-2（G6 审计 2026-10-01）：register 一并纳入按源降级 —— 注册失败
            # （标识符形态被拒 / 连接已关 / 名称冲突）同样只跳过该表，不得掀翻整次挂载。
            con.register(req.table, reader)
        except Exception as exc:  # 按源降级：不让一个源砸掉整次查询
            logger.warning("挂载 %s 失败（%s）: %s", req.table, spec.kind, exc)
            failures[req.table] = "source_mount_failed"
            continue
        mounted.append(req.table)
        entry = _MOUNTED_BY_CONNECTION.get(connection_key)
        if entry is None or entry[0]() is not con:
            entry = (weakref.ref(con), set())
            _MOUNTED_BY_CONNECTION[connection_key] = entry
        entry[1].add(req.table)
    return MountResult(tuple(mounted), failures)


def mount_all_for(con: Any, names: Sequence[str]) -> MountResult:
    """便捷入口：按表名挂载（无裁剪条件）。**hive 大范围扫描禁用此入口**（P0-5）。"""
    return mount(con, [MountRequest(table=n) for n in names])


def reset_cache() -> None:
    """测试与热重载用：清进程内缓存。"""
    _STATE.catalog = None
    _STATE.catalog_ok = False
    _STATE.specs = {}
    _STATE.source_errors = {}
    for con_ref, _ in list(_MOUNTED_BY_CONNECTION.values()):
        con = con_ref()
        if con is not None:
            _clear_mounts(con)
