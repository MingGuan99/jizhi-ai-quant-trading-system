"""Lakehouse REST 路由 (Phase 2 S2.1-S2.3 L1 集成, 2026-05-24; 湖仓重设计 A2 换芯).

把 ``my_trader_pkg/lakehouse`` 模块 (挂载层 source_registry + DuckDB reader
+ in-house FeatureStore) 暴露给前端 ``LakehouseView``, 让用户在浏览器看到:

- 挂载源清单 (hive 行情 / Iceberg 分析表 / intel.sqlite / hx_state*.db)
- 4 个标准 FeatureView 元数据
- 跑 read-only DuckDB SQL ad-hoc 查询

**A2 换芯 (2026-10-02, 湖仓分析面重设计 SPEC §4)**: 端点内部从
「pyiceberg catalog 直查 + register_all 整表物化」改为经
``source_registry`` 挂载层（流式 reader, 每查询重建）。JSON 形状、SQL 安全面、
鉴权、限流、加固顺序**零改动**; 变化面:
- 表语义: Iceberg 表挂载名带 ``iceberg_`` 前缀, ``quotes`` = hive 录制权威
  (SPEC §2.3 命名口径, /catalog 明示)
- 缺 pyiceberg 时 hive/sqlite 源仍可查（按源降级, A1 的挂载层能力贯通到端点）
- ``/query`` 新增**可选** ``tables``/``date_range`` 参数声明挂载面;
  hive 源无 date_range 诚实拒绝（LH-010, 防无裁剪全表扫打挂客户机）

红线
====
- R1: lakehouse 不在 HFT engine 进程内, web_monitor 进程内构 DuckDB 连接单例 OK
- R3: 不暴露 via_channel 选择能力 (read-only 浏览)
- 注入安全: query 端点强制 SELECT-only + 关键字黑名单, 拒绝 INSERT/UPDATE/DELETE
  /DROP/ATTACH/COPY/EXPORT/PRAGMA
- 资源安全 (audit BUG-05): 连接级 memory_limit (lakehouse.query_memory_limit,
  默认 512MB, 须在 lock_configuration 前 SET) + /query 流式有界取数 —
  range()/generate_series() 等表函数不受黑名单与 external_access 约束,
  两层防线防大查询在 max_rows 截断前 OOM

端点
====
- ``GET /api/lakehouse/health``                各源可达性 (hive/iceberg/sqlite)
- ``GET /api/lakehouse/catalog``               namespace + 挂载源清单 + id 口径
- ``GET /api/lakehouse/tables/{table}/stats``  表详情 (列 / 行数 / 最新 frame_ts)
- ``GET /api/lakehouse/tables/{table}/preview``  预览 (?limit ≤ 200; hive 须 ?ds&de)
- ``GET /api/lakehouse/feature_views``         4 个 STANDARD_FEATURE_VIEWS + 注册状态
- ``POST /api/lakehouse/query``                ad-hoc DuckDB SQL (SELECT-only, admin)
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as _dt
import logging
import math
import os
import re
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from . import lakehouse_feature_service as _feature_service
from . import lakehouse_schemas as _ls

try:
    from ..auth import User, get_current_user, require_admin
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin

logger = logging.getLogger(__name__)

lakehouse_router = APIRouter(prefix="/api/lakehouse", tags=["lakehouse"])
lakehouse_router.include_router(_feature_service.feature_router)

# K1-006: /query 时长上限（秒）。memory_limit 只兜内存算子，纯 CPU 流式查询需独立 wall-clock 超时；非法值回退默认。
_QUERY_TIMEOUT_RE = re.compile(r"^\d+(\.\d+)?$")
_DEFAULT_QUERY_TIMEOUT_SEC = 30.0

# K1-006: DuckDBReader 线程不安全 —— 所有 reader 操作（含构造）串行化到
# 单 worker 线程池。相比「事件循环内直接同步调用」的旧方案，同一时刻仍只有一个
# 线程碰连接（线程安全保证不变），但事件循环不再被慢查询占死，且可用
# asyncio.wait_for 施加查询超时。超时后查询在 worker 上继续跑完（shield），
# 后续请求自然排队，形成背压。
_READER_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="lakehouse-reader")
# 只有一个 worker 时，超时任务会继续占用该 worker；限制“运行中 + 排队中”
# 的总数，避免大量已超时请求把 ThreadPoolExecutor 的无界队列撑满。
_READER_PENDING_CAPACITY = threading.BoundedSemaphore(2)

# K1-012: catalog 总览与单表 stats 元数据短 TTL 缓存。
_META_CACHE_TTL_SEC = 60.0
_STATS_CACHE_MAX_ENTRIES = 256
_META_CACHE_LOCK = threading.Lock()
_CATALOG_CACHE: dict[str, Any] = {"ts": 0.0, "payload": None}
_STATS_CACHE: dict[tuple[str, tuple[str, str] | None], dict[str, Any]] = {}


# ──────────────────────────────────────────────────────────────────
# Lazy import (与 kg.py / ab_live.py 同模式; A2 起按依赖面拆两条装载路径)
# ──────────────────────────────────────────────────────────────────


def _sys_path_fallback() -> None:
    """裸跑 web_monitor（不经包安装）时把 my_trader_pkg 父目录挂进 sys.path。"""
    import sys
    from pathlib import Path as _P

    python_dir = _P(__file__).resolve().parent.parent.parent
    if str(python_dir) not in sys.path:
        sys.path.insert(0, str(python_dir))


def _require_query_stack() -> dict[str, Any]:
    """查询路径依赖装载（A2 换芯）：duckdb + source_registry + 有界取数。

    - duckdb 缺失 → 503 ``lakehouse_module_unavailable``（既有契约, e2e 钉死）
    - ``source_registry`` 及三个 Source 都不在顶层 import pyiceberg（A1）⇒
      缺 pyiceberg 的环境 hive/sqlite 源仍可查询; Iceberg 源由 registry
      按源降级（source_errors 记原因, 不掀翻其他源）。
    """
    try:
        import duckdb

        from my_trader_pkg.lakehouse import source_registry
        from my_trader_pkg.lakehouse.duckdb_reader import query_arrow_limited_rows
    except ImportError:
        try:
            _sys_path_fallback()
            import duckdb

            from my_trader_pkg.lakehouse import source_registry
            from my_trader_pkg.lakehouse.duckdb_reader import query_arrow_limited_rows
        except Exception as exc:
            logger.warning("lakehouse 查询栈导入失败: %s", exc)
            raise HTTPException(status_code=503, detail="lakehouse_module_unavailable") from exc
    return {
        "duckdb": duckdb,
        "registry": source_registry,
        "query_limited": query_arrow_limited_rows,
    }


def _require_feature_views() -> Any:
    """``/feature_views`` 专用（feature_views 模块, 与查询栈分离）。"""
    try:
        from my_trader_pkg.lakehouse.feature_views import STANDARD_FEATURE_VIEWS
    except ImportError:
        try:
            _sys_path_fallback()
            from my_trader_pkg.lakehouse.feature_views import STANDARD_FEATURE_VIEWS
        except Exception as exc:
            logger.warning("feature_views 导入失败: %s", exc)
            raise HTTPException(status_code=503, detail="lakehouse_module_unavailable") from exc
    return STANDARD_FEATURE_VIEWS


# ──────────────────────────────────────────────────────────────────
# DuckDB 连接进程内单例 (A2 换芯: 不再经 DuckDBReader/catalog 构造,
# 只服务挂载层 —— source_registry.mount + query_arrow_limited_rows)
# ──────────────────────────────────────────────────────────────────


_reader_lock = threading.Lock()
_reader_singleton: Any = None
_reader_namespace = "hx"

# B2-07 (J4 batch2A 2026-10-24): 连接加固降级留痕（丢 memory_limit / 仅黑名单）。
# 元组只增不改（GIL 原子读），写方全部在 _reader_lock 内；/health 暴露。
_HARDENING_DEGRADED: tuple[str, ...] = ()


def _configured_namespace(registry: Any) -> str:
    """从注册表读取唯一 Iceberg namespace，保留旧默认作为降级。"""
    try:
        value = registry.namespace()
    except Exception as exc:
        logger.warning("读取 lakehouse namespace 失败，回退 hx: %s", exc)
        value = _reader_namespace
    return str(value or _reader_namespace)


# —— /query DuckDB 连接内存上限 (audit BUG-05, 2026-06-12) ——
# 只接受 "数字+单位" 形态, 防配置值把别的语句注进 SET; 非法值回退默认并告警。
_MEMORY_LIMIT_RE = re.compile(r"^\d+(\.\d+)?\s*(B|KB|MB|GB|TB|KiB|MiB|GiB|TiB)$", re.IGNORECASE)
_DEFAULT_QUERY_MEMORY_LIMIT = "512MB"


def _resolve_query_memory_limit() -> str:
    """读 ``lakehouse.query_memory_limit`` (MT_LAKEHOUSE_QUERY_MEMORY_LIMIT)。

    任何读取 / 校验失败都回退默认 512MB — 上限宁可保守也不能缺席。
    优先直读环境变量（ConfigManager 单例在进程级缓存，reader 构造时可能与
    实际 env 不同步；此函数仅在 singleton 初始化时调用一次，直读 env 安全）。
    """
    env_direct = os.environ.get("MT_LAKEHOUSE_QUERY_MEMORY_LIMIT", "").strip()
    if env_direct:
        if _MEMORY_LIMIT_RE.match(env_direct):
            return env_direct
        logger.warning(
            "MT_LAKEHOUSE_QUERY_MEMORY_LIMIT=%r 非法 (需 '512MB' 形态), 回退 %s",
            env_direct,
            _DEFAULT_QUERY_MEMORY_LIMIT,
        )
        return _DEFAULT_QUERY_MEMORY_LIMIT
    try:
        from my_trader_pkg.configs import get_config

        raw = get_config().get_str("lakehouse.query_memory_limit", _DEFAULT_QUERY_MEMORY_LIMIT)
    except Exception as exc:
        logger.warning(
            "读取 lakehouse.query_memory_limit 失败, 回退 %s: %s",
            _DEFAULT_QUERY_MEMORY_LIMIT,
            exc,
        )
        return _DEFAULT_QUERY_MEMORY_LIMIT
    raw = (raw or "").strip()
    if not _MEMORY_LIMIT_RE.match(raw):
        logger.warning(
            "lakehouse.query_memory_limit=%r 非法 (需 '512MB' 形态), 回退 %s",
            raw,
            _DEFAULT_QUERY_MEMORY_LIMIT,
        )
        return _DEFAULT_QUERY_MEMORY_LIMIT
    return raw


def _resolve_query_timeout() -> float:
    """读 ``MT_LAKEHOUSE_QUERY_TIMEOUT_SEC``, 非法或非正值回退默认 30s (K1-006)。"""
    raw_env = os.environ.get("MT_LAKEHOUSE_QUERY_TIMEOUT_SEC", "").strip()
    if raw_env and _QUERY_TIMEOUT_RE.match(raw_env):
        value = float(raw_env)
        if value > 0:
            return value
    return _DEFAULT_QUERY_TIMEOUT_SEC


async def _reader_call(fn: Callable[..., Any], *args: Any, timeout: float | None = None) -> Any:
    """把 DuckDB 操作串行化到单 worker 线程并支持超时 (K1-006)。

    超时用 shield 保护: 查询在 worker 上继续执行完, 后续请求排队形成背压,
    不会半截取消留下状态损坏的连接。
    """
    if not _READER_PENDING_CAPACITY.acquire(blocking=False):
        raise HTTPException(status_code=429, detail="lakehouse_reader_busy")
    loop = asyncio.get_running_loop()
    try:
        fut = loop.run_in_executor(_READER_EXECUTOR, fn, *args)
    except BaseException:
        _READER_PENDING_CAPACITY.release()
        raise
    fut.add_done_callback(lambda _done: _READER_PENDING_CAPACITY.release())
    if timeout is None:
        timeout = _resolve_query_timeout()
    try:
        return await asyncio.wait_for(asyncio.shield(fut), timeout)
    except TimeoutError as exc:
        raise HTTPException(status_code=408, detail="query_timeout") from exc


def _stats_sql(table: str, want_max_ts: bool) -> tuple[str, str | None]:
    """table_stats 的 count/max SQL（table 已由端点按注册表 404 白名单校验）。

    构造与调用分离: 标识符不做参数化（DuckDB view 名的语法约束）,
    防御在端点白名单校验处。
    """
    if not want_max_ts:
        return (f'SELECT count(*) FROM "{table}"', None)  # nosec B608 —— 白名单表名
    return (  # nosec B608 —— table 来自注册表白名单（端点已 404 校验）
        f'SELECT count(*) FROM "{table}"',  # nosec B608
        f'SELECT max(frame_ts) FROM "{table}"',  # nosec B608
    )


def _preview_sql(table: str, limit: int, has_frame_ts: bool) -> str:
    """preview 的 SELECT SQL（table 已由端点 404 白名单校验, 非用户输入）。"""
    if has_frame_ts:
        return f'SELECT * FROM "{table}" ORDER BY frame_ts DESC LIMIT {limit}'  # nosec B608 —— table 已由端点 404 白名单校验，limit 为内部整数
    return f'SELECT * FROM "{table}" LIMIT {limit}'  # nosec B608


def _has_frame_ts_column(registry: Any, table: str) -> bool:
    """表是否含 frame_ts 列（决定 stats/preview 是否取 max/ORDER BY frame_ts）。"""
    has = False
    try:
        has = "frame_ts" in registry.columns_of(table)
    except Exception:
        logger.debug("columns_of 不可用, 按 frame_ts 缺失处理", exc_info=True)
    return has


def _reader_stats_op(
    stack: dict[str, Any], table: str, date_range: tuple[str, str] | None
) -> dict[str, Any]:
    """worker 线程内执行 table_stats：挂载 → count(*) + max(frame_ts)。

    取数统一走 :func:`query_arrow_limited_rows`（A1 抽出的存储无关有界
    路径, 取数侧只有一份实现）。hive 源无 date_range 时不计算行数
    （无裁剪全表扫在 10⁹ 行量级会打挂客户机, LH-010）——
    row_count/latest_ts 返回 None, 由端点在响应里说明。"""
    registry = stack["registry"]
    con = _get_connection(stack)
    from my_trader_pkg.lakehouse.source_registry import MountRequest

    def _remount() -> None:
        req = (
            MountRequest(table=table, date_range=date_range)
            if date_range
            else MountRequest(table=table)
        )
        result = registry.mount(con, [req])
        if table not in result.mounted:
            raise HTTPException(status_code=503, detail="source_unavailable")

    # reader 单次消费（SPEC §5.4）⇒ 每条 SQL 前都必须重新挂载, 不能共享。
    _remount()
    sql_count, sql_max = _stats_sql(table, want_max_ts=_has_frame_ts_column(registry, table))
    tbl, _ = stack["query_limited"](con, sql_count, 1)
    row_count = int(tbl.column(0)[0].as_py()) if tbl.num_rows else 0
    latest_ts = None
    if sql_max:
        _remount()
        tbl2, _ = stack["query_limited"](con, sql_max, 1)
        got = tbl2.column(0)[0].as_py() if tbl2.num_rows else None
        if got is not None:
            latest_ts = str(got)
    return {"row_count": row_count, "latest_ts": latest_ts, "exists": True}


def _invalidate_meta_cache() -> None:
    """测试辅助: 清空 catalog/stats 元数据缓存。"""
    with _META_CACHE_LOCK:
        _CATALOG_CACHE["ts"] = 0.0
        _CATALOG_CACHE["payload"] = None
        _STATS_CACHE.clear()


def _get_connection(stack: dict[str, Any]) -> Any:
    """获取进程内 DuckDB 连接单例（A2 换芯：不再经 DuckDBReader/catalog）。

    线程安全 (K1-006 契约不变): DuckDB connection **线程不安全**。所有操作
    （含本函数构造）一律经 ``_reader_call`` / ``_reader_op`` 走单 worker 线程池
    (_READER_EXECUTOR, max_workers=1) — 同一时刻只有一个线程碰连接, 事件循环
    不被慢查询占死。**禁止**在 endpoint 内直接同步调用。

    安全加固 (深度防御 P0, 顺序契约不变 —— memory_limit 先于 lock):
    - ``enable_external_access=false`` + ``memory_limit``（audit BUG-05,
      上限 512 MiB 被测试钉死）经 ``duckdb.connect(config=...)`` 在建连时
      一次性注入（等价于原「SET 先于锁」的顺序, 且建连参数无法被后续
      SQL 篡改）; 配置参数不兼容时先显式 SET 外部访问关闭，失败则拒绝
      建连，不以未加固的裸连接继续。
    - ``SET lock_configuration=true`` 恒在最后执行（常量语句, 锁死后
      任何 SET 都被拒）。
    - 表挂载按查询重建（``source_registry.mount``, reader 单次消费),
      挂进来的只有 Arrow RecordBatchReader, 无外部访问面。
    """
    global _reader_singleton, _HARDENING_DEGRADED
    if _reader_singleton is not None:
        return _reader_singleton
    with _reader_lock:
        if (_cached := globals().get("_reader_singleton")) is not None:
            return _cached
        duckdb_mod = stack["duckdb"]
        mem_limit: str | None = None
        con: Any = None
        try:
            mem_limit = _resolve_query_memory_limit()
            con = duckdb_mod.connect(
                ":memory:",
                config={"enable_external_access": False, "memory_limit": mem_limit},
            )
        except Exception as exc:
            # 某些 DuckDB 版本/构建不接受 connect(config=...)。降级时仍必须
            # 先显式关闭外部访问；裸连接直接继续会让 SELECT 文件路径语法
            # 绕过字符串黑名单，形成安全 fail-open。
            mem_limit = None
            _HARDENING_DEGRADED += (
                f"connect_config_fallback: memory_limit 未生效 ({type(exc).__name__})",
            )
            logger.warning("DuckDB connect 加固配置失败，尝试显式 SET 外部访问: %s", exc)
            try:
                con = duckdb_mod.connect(":memory:")
                con.execute("SET enable_external_access=false")
            except Exception as fallback_exc:
                if con is not None:
                    with contextlib.suppress(Exception):
                        con.close()
                raise RuntimeError("DuckDB 安全配置失败：无法关闭外部访问") from fallback_exc
        try:
            con.execute("SET lock_configuration=true")
            logger.debug(
                "DuckDB connection 已加固: enable_external_access=false + "
                "memory_limit=%s + lock_configuration=true",
                mem_limit,
            )
        except Exception as exc:
            # 老版 DuckDB 可能不支持该 setting; 落到黑名单防御即可。
            _HARDENING_DEGRADED = _HARDENING_DEGRADED + (
                f"lock_configuration_failed: SET lock_configuration=true 被拒 ({type(exc).__name__})",
            )
            logger.warning("DuckDB lock_configuration 失败 (仅黑名单生效): %s", exc)
        _reader_singleton = con
        return con


def _reset_reader_singleton() -> None:
    """测试辅助: 清掉连接单例；降级留痕一并重置（重建后仍降级会再标记）。"""
    global _reader_singleton, _HARDENING_DEGRADED
    with _reader_lock:
        if _reader_singleton is not None:
            with contextlib.suppress(Exception):
                _reader_singleton.close()
        _reader_singleton = None
        _HARDENING_DEGRADED = ()


# ──────────────────────────────────────────────────────────────────
# SQL 安全校验
# ──────────────────────────────────────────────────────────────────


# 禁用关键字列表 — DuckDB 的全部 DDL/DML/系统命令 + 文件访问表函数族。
# 注意: 这是字符串级别的防御 (深度防御中的最外层), 后续真正执行的连接也设了
# ``enable_external_access=false`` 做第二层防护。前置黑名单可以让恶意 SQL 在
# 400 阶段就被挡住, 不浪费 DuckDB execute 时间。
#
# 安全教训 (2026-05-24 code-auditor P0):
# DuckDB 的 read_csv / read_parquet / read_json / glob 等表函数走 SELECT 语法,
# **不属于** DDL/DML 关键字, 必须显式列入黑名单。 仅靠 "首词必须 SELECT" 不够。
_FORBIDDEN_KEYWORDS: tuple[str, ...] = (
    # —— DDL / DML / 系统命令 ——
    "insert",
    "update",
    "delete",
    "drop",
    "alter",
    "create",
    "truncate",
    "replace",
    "merge",
    "attach",
    "detach",
    "copy",
    "export",
    "import",
    "pragma",
    "set",
    "load",
    "install",
    "vacuum",
    "checkpoint",
    "force",
    "call",
    # —— DuckDB 表函数族 (P0 — 防止 admin 越权读 lakehouse 外的任意本地文件) ——
    "read_csv",
    "read_csv_auto",
    "read_parquet",
    "read_json",
    "read_json_auto",
    "read_blob",
    "read_text",
    "sniff_csv",
    "glob",
    "parquet_scan",
    "iceberg_scan",
    # K2-129 (2026-08-16)：DuckDB 扩展安装时其余可读外部文件的表函数 ——
    # 旧清单与前端 FORBIDDEN_SQL 同步缺失，`select * from delta_scan('/x')` 类查询
    # 可穿透两侧校验。与前端 lib/lakehouseSql.ts 同步补齐，勿单边增删。
    "delta_scan",
    "sqlite_scan",
    "postgres_scan",
    "mysql_scan",
)

# 注释 / 多语句分隔符
_COMMENT_OR_MULTI: tuple[str, ...] = ("--", "/*", "*/", ";")

# 仅允许以下开头 (BNF 简化版): SELECT / WITH (CTE) / DESCRIBE / SHOW / EXPLAIN.
# SHOW 在 DuckDB 是 read-only, DESCRIBE 也是; EXPLAIN 不执行。
_ALLOWED_PREFIXES: tuple[str, ...] = ("select", "with", "describe", "show", "explain")


def _validate_select_only(sql: str) -> None:
    """简单且保守的 SQL 安全校验。任何不通过都抛 HTTPException(400)。

    策略: 去空白后必须以 _ALLOWED_PREFIXES 开头; 不允许 ``;``（多语句）或
    注释（规避绕过）; **单词边界** 出现 _FORBIDDEN_KEYWORDS 任何一个 → 拒
    （``\\b`` 边界避免误伤, e.g. ``select * from updated_orders`` 不会被
    ``update`` 误中, 因为后面跟 ``d`` 而非边界）。
    """
    if not sql or not sql.strip():
        raise HTTPException(status_code=400, detail="sql_required")
    s = sql.strip().lower()
    first_token = s.split(None, 1)[0] if s.split() else ""
    if first_token not in _ALLOWED_PREFIXES:
        raise HTTPException(
            status_code=400,
            detail=f"sql_not_select_only: first token must be one of {_ALLOWED_PREFIXES}",
        )
    for sep in _COMMENT_OR_MULTI:
        if sep in s:
            raise HTTPException(
                status_code=400,
                detail=f"sql_contains_forbidden_separator: {sep!r}",
            )
    for kw in _FORBIDDEN_KEYWORDS:
        # \b ... \b 单词边界 — 防止 column 名误中
        if re.search(rf"\b{re.escape(kw)}\b", s):
            raise HTTPException(
                status_code=400,
                detail=f"sql_contains_forbidden_keyword: {kw!r}",
            )


# ──────────────────────────────────────────────────────────────────
# Pydantic schemas
# ──────────────────────────────────────────────────────────────────

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _validate_date_range(
    date_range: Sequence[str | None] | None,
) -> tuple[str, str] | None:
    """``date_range`` 参数校验（YYYY-MM-DD 二元组, hive 裁剪窗口）。"""
    if date_range is None:
        return None
    if len(date_range) != 2:
        raise HTTPException(
            status_code=400,
            detail="invalid_date_range: 需 ['YYYY-MM-DD','YYYY-MM-DD'] 二元组",
        )
    start, end = date_range
    if not start or not end:
        raise HTTPException(status_code=400, detail="invalid_date_range: 缺起/止日期")
    if not (_ISO_DATE_RE.match(start) and _ISO_DATE_RE.match(end)):
        raise HTTPException(
            status_code=400,
            detail="invalid_date_range: 需 ['YYYY-MM-DD','YYYY-MM-DD'] 二元组",
        )
    try:
        _dt.date.fromisoformat(start)
        _dt.date.fromisoformat(end)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid_date_range: 日期不存在") from None
    if start > end:
        raise HTTPException(status_code=400, detail="invalid_date_range: start > end")
    return (start, end)


def _mount_requests(
    registry: Any,
    tables: list[str] | None,
    date_range: tuple[str, str] | None,
    *,
    default_all_iceberg: bool = True,
) -> list[Any]:
    """把端点的 ``tables``/``date_range`` 参数翻译成 MountRequest 列表。

    - ``tables=None`` → 默认挂全部 Iceberg 表（等价换芯前 ``register_all``
      的可查面; ``default_all_iceberg=False`` 时返回空 = 不挂任何表）
    - 显式 ``tables`` → 逐个校验在注册表内（400 ``table_not_in_catalog``）
    - hive 源必须带 ``date_range``（400 ``hive_requires_date_range``,
      LH-010: 无裁剪的 hive 全表扫在 10⁹ 行量级会打挂客户机, 诚实拒绝）
    - 不自研 SQL 解析器（SPEC §2.3: 挂载面由调用方显式声明）
    """
    from my_trader_pkg.lakehouse.source_registry import MountRequest

    specs = registry.specs()
    if tables is None:
        if not default_all_iceberg:
            return []
        return [MountRequest(table=name) for name, spec in specs.items() if spec.kind == "iceberg"]
    if len(tables) > 32:
        raise HTTPException(status_code=400, detail="too_many_tables: ≤32")
    reqs: list[Any] = []
    for name in tables:
        spec = specs.get(name)
        if spec is None:
            raise HTTPException(status_code=400, detail=f"table_not_in_catalog: {name}")
        if spec.kind == "hive" and date_range is None:
            raise HTTPException(
                status_code=400,
                detail="hive_requires_date_range: quotes 是录制权威 hive 源, "
                "无裁剪全表扫会打挂数据面, 请同批传 date_range",
            )
        req = (
            MountRequest(table=name, date_range=date_range)
            if (spec.kind == "hive" and date_range is not None)
            else MountRequest(table=name)
        )
        reqs.append(req)
    return reqs


class QueryRequest(BaseModel):
    sql: str = Field(..., min_length=1, max_length=4096)
    max_rows: int = Field(200, ge=1, le=1000)
    # A2（LH-010）: 可选挂载声明。不传 = 只挂 Iceberg 表（换芯前可查面）;
    # 查 hive/sqlite 源必须显式列出; hive 源还须给 date_range（结构化裁剪）。
    tables: list[str] | None = Field(None, max_length=32)
    date_range: list[str] | None = Field(None, min_length=2, max_length=2)


# ──────────────────────────────────────────────────────────────────
# Endpoints
# ──────────────────────────────────────────────────────────────────


@lakehouse_router.get("/health", response_model=_ls.LakehouseHealthOut)
async def health(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """各数据源可达性（A2 换芯：hive / iceberg / sqlite 三源分列）。
    单个源不可用（如缺 pyiceberg ⇒ Iceberg 源降级）不再让整体 503 ——
    ``sources`` 逐源给出 ok / 原因, ``catalog_ok`` 专指 Iceberg 源。
    """
    stack = _require_query_stack()
    registry = stack["registry"]

    def _scan() -> dict[str, Any]:
        specs = registry.specs()
        errors = registry.source_errors()
        kinds = {s.kind for s in specs.values()}
        sources: dict[str, str] = {}
        for kind in ("hive", "iceberg", "sqlite"):
            # SQLite 注册表把不可用原因按具体库键记录（intel/state），
            # 响应仍按对外三类源聚合，避免把权限/损坏误报成 not_mounted。
            error_keys = {kind}
            if kind == "sqlite":
                error_keys.update({"intel", "state"})
            if error_keys & errors.keys():
                # K1-013: 内部异常原文只进日志, 不回传客户端。
                reasons = [errors[key] for key in error_keys if key in errors]
                logger.warning("分析源 %s 不可用: %s", kind, "; ".join(reasons))
                sources[kind] = "unavailable"
            elif kind in kinds:
                sources[kind] = "ok"
            else:
                sources[kind] = "not_mounted"
        return {
            "success": True,
            "catalog_ok": "iceberg" in kinds,
            "namespace": _configured_namespace(registry),
            "sources": sources,
            "table_count": len(specs),
            "error": None,
            # B2-07: 连接加固降级显式留痕（正常 ok / 降级 degraded + 原因清单）。
            "hardening": "degraded" if _HARDENING_DEGRADED else "ok",
            "hardening_reasons": list(_HARDENING_DEGRADED),
        }

    return await _reader_call(_scan)


@lakehouse_router.get("/catalog", response_model=_ls.LakehouseCatalogOut)
async def catalog_overview(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """挂载源清单总览（A2 换芯：从「5 张 Iceberg 表」扩为注册表全部源）。
    每源带 id 口径（LH-006: 跨源 join 前显式映射, 防静默空结果）与 note（LH-010）。
    """
    stack = _require_query_stack()
    registry = stack["registry"]

    # K1-012: 短 TTL 缓存, 避免每次请求同步重扫源元数据。
    now = time.monotonic()
    with _META_CACHE_LOCK:
        cached = _CATALOG_CACHE["payload"]
        if cached is not None and now - _CATALOG_CACHE["ts"] < _META_CACHE_TTL_SEC:
            return cached

    def _scan() -> dict[str, Any]:
        specs = registry.specs()
        errors = registry.source_errors()
        tables_info = [
            {
                "name": s.name,
                "kind": s.kind,
                "id_column": s.id_column,
                "id_format": s.id_format,
                "note": s.note,
            }
            for s in sorted(specs.values(), key=lambda x: (x.kind, x.name))
        ]
        return {
            "success": True,
            "namespace": _configured_namespace(registry),
            "tables": tables_info,
            "catalog_ok": any(s.kind == "iceberg" for s in specs.values()),
            # K1-013: 异常原文只进日志, 响应只给逐源 unavailable 状态
            "sources_unavailable": {
                ("sqlite" if k in {"intel", "state"} else k): "unavailable" for k in errors
            },
        }

    payload = await _reader_call(_scan)
    with _META_CACHE_LOCK:
        _CATALOG_CACHE["ts"] = now
        _CATALOG_CACHE["payload"] = payload
    return payload


@lakehouse_router.get("/tables/{table}/stats", response_model=_ls.LakehouseTableStatsOut)
async def table_stats(
    table: str,
    ds: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
    de: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """单表详情: 字段定义 + 行数 + 最新 frame_ts（A2 换芯: 白名单扩为注册表全部源，
    404 ``table_not_in_catalog`` 契约不变）。hive 源（quotes）行数只在带
    ``?ds=&de=`` 裁剪窗口时计算（LH-010）; 其余源直接 count。
    """
    stack = _require_query_stack()
    registry = stack["registry"]
    spec = registry.specs().get(table)
    if spec is None:
        raise HTTPException(status_code=404, detail="table_not_in_catalog")

    date_range = _validate_date_range([ds, de] if (ds is not None or de is not None) else None)

    # K1-012: 短 TTL 缓存, 避免每次请求全表 count/max。
    now = time.monotonic()
    with _META_CACHE_LOCK:
        cache_key = (table, date_range)
        cached = _STATS_CACHE.get(cache_key)
        if cached is not None and now - cached["ts"] < _META_CACHE_TTL_SEC:
            return cached["payload"]

    def _fields_op() -> list[dict[str, Any]]:
        """字段定义（iceberg 走 schema.field_id; hive/sqlite 走列清单）。"""
        if spec.kind == "iceberg":
            from my_trader_pkg.lakehouse.iceberg_catalog import get_catalog

            ice_schema = get_catalog().load_table(spec.locator).schema()
            return [
                {
                    "field_id": f.field_id,
                    "name": str(f.name),
                    "type": str(f.field_type),
                    "required": bool(f.required),
                    "doc": f.doc or "",
                }
                for f in ice_schema.fields
            ]
        cols = registry.columns_of(table)
        if spec.kind == "sqlite":
            db_key, tbl = spec.locator.split(".", 1)
            from my_trader_pkg.lakehouse.sources import sqlite_source

            path = registry._sqlite_dbs().get(db_key)
            declared = dict(sqlite_source.table_columns(path, tbl)) if path is not None else {}
        else:  # hive
            declared = {}
        return [
            {
                "field_id": None,
                "name": c,
                "type": str(declared.get(c) or "string"),
                "required": False,
                "doc": "",
            }
            for c in cols
        ]

    try:
        fields = await _reader_call(_fields_op)
    except HTTPException:
        # 429/408 是共享 reader 的并发/超时语义，不能伪装成源字段为空。
        raise
    except Exception as exc:
        # specs() 与字段读取间可能文件轮换/权限变化/源暂不可用；按源降级不升 500。
        logger.warning("table_stats 字段读取失败 %s（%s）: %s", table, spec.kind, exc)
        raise HTTPException(status_code=503, detail="source_unavailable") from exc

    row_count: int | None = None
    latest_ts: str | None = None
    exists = False
    hive_without_window = spec.kind == "hive" and date_range is None
    if not hive_without_window:
        try:
            got = await _reader_call(_reader_stats_op, stack, table, date_range)
            row_count = got["row_count"]
            latest_ts = got["latest_ts"]
            exists = got["exists"]
        except HTTPException:
            raise
        except Exception as exc:
            # B2-08: 统计失败不得沉默成「不存在」/不得进缓存固化误报，显式降级留痕。
            logger.warning("table_stats 统计读取失败 %s（%s）: %s", table, spec.kind, exc)
            raise HTTPException(status_code=503, detail="source_unavailable") from exc

    payload: dict[str, Any] = {
        "success": True,
        "table": table,
        "namespace": _configured_namespace(registry),
        "kind": spec.kind,
        "exists": exists,
        "row_count": row_count,
        "latest_ts": latest_ts,
        "field_count": len(fields),
        "fields": fields,
        "stats_degraded": False,
        "note": (
            "hive 录制权威源：行数/最新时间需带 ?ds=&de= 裁剪窗口（LH-010）"
            if hive_without_window
            else spec.note
        ),
    }
    # 仅完整成功进入缓存；源失败已在上方抛出，允许下一请求重试。
    with _META_CACHE_LOCK:
        _STATS_CACHE[cache_key] = {"ts": time.monotonic(), "payload": payload}
        while len(_STATS_CACHE) > _STATS_CACHE_MAX_ENTRIES:
            oldest_key = min(_STATS_CACHE, key=lambda key: _STATS_CACHE[key]["ts"])
            _STATS_CACHE.pop(oldest_key, None)
    return payload


@lakehouse_router.get("/tables/{table}/preview", response_model=_ls.LakehousePreviewOut)
async def table_preview(
    table: str,
    limit: int = Query(20, ge=1, le=200),
    ds: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
    de: str | None = Query(None, pattern=r"^\d{4}-\d{2}-\d{2}$"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """预览 N 行 (按 frame_ts 倒序; limit ≤ 200)。A2 换芯: 白名单扩为注册表;
    hive 源（quotes）**必须**带 ``?ds=&de=`` 裁剪窗口, 否则 400
    ``hive_requires_date_range``（LH-010: 无裁剪全表物化会打挂数据面）;
    源挂载失败返回 503，成功空表保留列名及 ``exists=True``。
    """
    stack = _require_query_stack()
    registry = stack["registry"]
    spec = registry.specs().get(table)
    if spec is None:
        raise HTTPException(status_code=404, detail="table_not_in_catalog")

    date_range = _validate_date_range([ds, de] if (ds is not None or de is not None) else None)
    if spec.kind == "hive" and date_range is None:
        raise HTTPException(
            status_code=400,
            detail="hive_requires_date_range: quotes 是录制权威 hive 源, "
            "预览须带 ?ds=&de= 裁剪窗口",
        )

    def _preview_op() -> Any:
        from my_trader_pkg.lakehouse.source_registry import MountRequest

        con = _get_connection(stack)
        req = (
            MountRequest(table=table, date_range=date_range)
            if date_range
            else MountRequest(table=table)
        )
        result = registry.mount(con, [req])
        if table not in result.mounted:
            raise HTTPException(status_code=503, detail="source_unavailable")
        sql = _preview_sql(table, int(limit), _has_frame_ts_column(registry, table))
        arrow_tbl, _ = stack["query_limited"](con, sql, int(limit))
        return arrow_tbl

    try:
        arrow_tbl = await _reader_call(_preview_op)
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning("preview 查询失败 %s: %s", table, exc)
        raise HTTPException(status_code=500, detail="preview_failed") from exc
    rows = [{k: _jsonable(v) for k, v in row.items()} for row in arrow_tbl.to_pylist()]
    columns = list(arrow_tbl.schema.names)

    return {
        "success": True,
        "table": table,
        "exists": True,
        "limit": limit,
        "columns": columns,
        "rows": rows,
    }


@lakehouse_router.get("/feature_views", response_model=_ls.LakehouseFeatureViewsOut)
async def feature_views(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """列出 4 个 STANDARD_FEATURE_VIEWS 的元数据 (entity / field / TTL / source_table)。"""
    views_meta = _require_feature_views()
    views = []
    for v in views_meta:
        views.append(
            {
                "name": v.name,
                "entities": [
                    {"name": e.name, "join_key": e.join_key, "description": e.description}
                    for e in v.entities
                ],
                "schema": [
                    {"name": f.name, "dtype": f.dtype, "description": f.description}
                    for f in v.schema
                ],
                "source_table": v.source_table,
                "timestamp_column": v.timestamp_column,
                "ttl_seconds": v.ttl_seconds,
                "online": v.online,
                "description": v.description,
            }
        )
    return {
        "success": True,
        "implementation": "in-house",
        "implementation_note": (
            "本仓自研 Feast 风格 FeatureStore (无 feast 依赖), "
            "ADR 见 my_trader_pkg/lakehouse/feature_server.py 文件头"
        ),
        "total": len(views),
        "views": views,
    }


@lakehouse_router.post("/query", response_model=_ls.LakehouseQueryOut)
async def query(
    body: QueryRequest = Body(...),
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """Admin ad-hoc DuckDB SQL (SELECT-only)。

    安全:
    - 关键字黑名单 + 必须以 SELECT/WITH/DESCRIBE/SHOW/EXPLAIN 开头
    - 单语句 (禁分号)
    - 结果行数硬限 (max_rows ≤ 1000) — 流式有界取数, 凑满即停, **不**全量
      物化后再截断 (audit BUG-05: range() 类无界结果会先撑爆进程内存)
    - 连接级 memory_limit 兜 DuckDB 内部算子内存 (见 _get_reader)
    """
    _validate_select_only(body.sql)
    stack = _require_query_stack()
    date_range = _validate_date_range(body.date_range)

    def _query_op() -> Any:
        registry = stack["registry"]
        con = _get_connection(stack)
        reqs = _mount_requests(registry, body.tables, date_range)
        result = registry.mount(con, reqs)
        if result.failures:
            raise HTTPException(status_code=503, detail="source_unavailable")
        return stack["query_limited"](con, body.sql, body.max_rows)

    try:
        arrow_tbl, truncated = await _reader_call(_query_op, timeout=_resolve_query_timeout())
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning("query 执行失败: %s", exc)
        raise HTTPException(status_code=400, detail="query_failed") from exc

    rows = [{k: _jsonable(v) for k, v in row.items()} for row in arrow_tbl.to_pylist()]
    columns = list(arrow_tbl.schema.names)

    return {
        "success": True,
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "truncated": truncated,
        "max_rows": body.max_rows,
    }


# ──────────────────────────────────────────────────────────────────
# 辅助
# ──────────────────────────────────────────────────────────────────


def _jsonable(value: Any) -> Any:
    """把 Arrow 标量转成 JSON 安全的值 (datetime → ISO string, bytes → hex)。

    K1-011: NaN/±Inf 直接透传会被 Starlette JSONResponse (allow_nan=False)
    炸掉整份响应, 统一转 None。
    """
    if value is None:
        return None
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, bytes):
        return value.hex()
    # datetime / date / pa scalar — 用 str() 兜底足够
    try:
        # pandas / arrow / datetime 的 isoformat 都能走 str()
        return str(value)
    except Exception:
        return repr(value)


__all__ = ["lakehouse_router"]
