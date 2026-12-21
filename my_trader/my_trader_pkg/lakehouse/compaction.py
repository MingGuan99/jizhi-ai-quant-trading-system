"""日终治理：hive 分区 compaction + retention + Iceberg 快照过期（湖仓重设计 A3）。

SPEC §4-A3 ②③④：治理补齐 —— 60s flush ⇒ 单标的 ~240 part/日的 hive 小文件
合并；``sweep_quotes_retention`` 从「生产零调用方」接为日终治理的一环
（D-6；**2026-10-06 用户裁决后该环只观测不删**，见 market/data_retention.py）；
``expire_snapshots`` 保留窗口定值（默认 7 天 / 50 快照, §2.4 注：
裁掉的是长期归档, 保留的是读一致性）。

**写侧总开关（R-2 用户批复口径）**：``lakehouse.enabled`` 只管写侧
（录制/compaction/retention/批写入）—— 本入口在 ``run_daily_governance``
处自检, 关闭即整组治理 no-op；读侧（router/MCP）不读它, 维持
「缺依赖/未挂载 → 503」既有契约。

接线：``intel/run_batch.py`` afterclose 尾（``db_lifecycle`` 先例旁,
fail-safe：治理异常不得改变批结果）。
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.lakehouse.compaction")

#: 合并产物文件名（与 recorder 的 ``part-*.parquet`` 区分, 幂等重入不误吞）
COMPACTED_NAME = "part-compacted.parquet"

#: compacted 产物 schema metadata 键：已合并 part 的 ``(name, size, mtime_ns)``
#: 指纹清单（JSON）—— 重入时据此区分「上轮没删掉的残留 part」（只补删不重并）
#: 与「录制器重启后同名新写 part」（mtime 必变, 正常并入）。
_MERGED_PARTS_META_KEY = b"lakehouse_merged_parts"

#: 默认保留窗口（SPEC §2.4: 7 天 / 50 快照; MT_LAKEHOUSE_SNAPSHOT_* 可调）
DEFAULT_SNAPSHOT_RETENTION_DAYS = 7.0
DEFAULT_SNAPSHOT_RETAIN_LAST = 50


def _env_int(key: str, default: int) -> int:
    # env 读取走 env_utils 单源（code_debt_env_bypass 池禁 os.environ 直读）；
    # 非法值回退语义与 env_utils.env_int 对齐（其内部带 warning 留痕）。
    from my_trader_pkg.env_utils import env_int

    val = env_int(key, default)
    return val if val > 0 else default


def _env_float(key: str, default: float) -> float:
    from my_trader_pkg.env_utils import env_float

    val = env_float(key, default)
    return val if val > 0 else default


def _part_identity(p: Path) -> list[Any]:
    """part 文件的合并身份指纹 ``(name, size, mtime_ns)``。

    重入判等用名字不够 —— 录制器重启后 ``_scan_max_part_seq`` 会复用
    ``part-00000`` 等名字重写；mtime_ns 让「同名新写」可辨（重写必然晚于
    上一轮治理）。读取失败（文件被并发删掉等）返回 ``None`` 身份，调用方
    按「未知 → 保守并入」处理。
    """
    try:
        st = p.stat()
    except OSError:
        return [p.name, None, None]
    return [p.name, st.st_size, st.st_mtime_ns]


def _read_merged_identities(compacted: Path) -> list[list[Any]] | None:
    """读 compacted 产物 schema metadata 里记录的已合并 part 指纹。

    无该 metadata 键（旧版产物）返回 ``None`` —— 调用方退回旧语义
    （compacted 并入读集 + 全部残留 part 并入），不因缺指纹丢行。
    """
    import json

    import pyarrow.parquet as pq

    parsed: list[list[Any]] | None = None
    _read_failure: Exception | None = None
    try:
        schema = pq.read_schema(compacted)
        meta = schema.metadata or {}
        raw = meta.get(_MERGED_PARTS_META_KEY)
        if raw is not None:
            parsed = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        # 读不出指纹（旧产物/损坏）退回 None 的契约不变；失败经哨兵统一折叠,
        # 不折叠成 handler 返回值
        _read_failure = exc
    if _read_failure is not None or parsed is None:
        return None
    if not isinstance(parsed, list) or not all(isinstance(e, list) for e in parsed):
        return None
    return parsed


def compact_hive_date_partition(part_dir: Path) -> dict[str, Any]:
    """合并单个 ``date=`` 分区内的多 part 文件为单文件（幂等）。

    对账纪律（SPEC §6.4 ``test_compaction_rowwise_identical`` 的实现侧基础）：
    合并前行数总和 == 合并后行数（列序由 ``pa.concat_tables`` 保证一致）。
    分区内 ≤1 个 part 时 no-op；已合并过（只剩 compacted 产物）同样 no-op；
    混合态（既有 compacted 产物 + 新 part）必须把 compacted 并入读集后再合并。

    重入防翻倍（20261004 24h 审计）：上一轮「写 compacted 成功但删 part 部分
    失败」（Windows 并发 reader 持句柄即失败）后重入，若把残留 part 再并入
    读集会**重复**已合并的行。compacted 的 schema metadata 记录已合并 part 的
    ``(name, size, mtime_ns)`` 指纹：指纹吻合的残留 part 只补删不重并；
    同名新写（录制器重启归零重写）mtime 必变，正常并入。旧版产物无 metadata
    时退回旧语义（并入，可能重）—— 只丢防重不丢防丢。
    """
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq

    from my_trader_pkg.common.atomic_io import atomic_write_parquet, cleanup_stale_temp_files

    if not part_dir.is_dir():
        return {"part_dir": str(part_dir), "merged": 0, "rows": 0, "skipped": "not_a_dir"}
    # 崩溃残骸清扫（2026-10-12 审计 L1 清偿）：``atomic_write_parquet`` 硬崩溃
    # （强杀/断电，finally 来不及跑）会在分区目录留下 ``*.parquet.tmp.<pid>.<tid>``
    # 半成品且此前无任何清扫注册——读取方 glob 锚定 ``part-*.parquet`` 不受影响，
    # 但残骸只增不减。治理每轮顺手清本分区超龄 tmp（默认 >1 天，唯一权威实现
    # ``cleanup_stale_temp_files``，整体不抛、不触碰正式产物）；pattern 覆盖
    # part 与 compacted 两类写入面的同目录残骸。
    tmp_cleaned = cleanup_stale_temp_files(part_dir, ["*.parquet.tmp.*"])
    parts = sorted(p for p in part_dir.glob("part-*.parquet") if p.name != COMPACTED_NAME)
    compacted = part_dir / COMPACTED_NAME
    if len(parts) <= 1 and not compacted.exists():
        return {"part_dir": str(part_dir), "merged": 0, "rows": 0, "skipped": "le_one_part"}

    merged_before: list[list[Any]] | None = None
    if compacted.exists():
        merged_before = _read_merged_identities(compacted)

    if not parts:
        return {"part_dir": str(part_dir), "merged": 0, "rows": 0, "skipped": "already_compacted"}

    if merged_before is None:
        pending = list(parts)
    else:
        seen = {tuple(ident) for ident in merged_before}
        pending = [p for p in parts if tuple(_part_identity(p)) not in seen]

    tables = []
    total_rows = 0
    compacted_table = None
    if compacted.exists():
        # 混合态守卫（audit24h 2026-10-03 P1）：既有合并产物不并入读集的话，
        # 下方整体替换会静默丢弃上一轮已合并的全部行。现实触发路径：
        # ① 夜盘与 15:45 治理落同一 UTC 日界分区，治理后续写新 part；
        # ② 录制器重启后 ``_scan_max_part_seq`` 跳过 compacted 后缀归零重写 part-00000。
        compacted_table = pq.read_table(compacted)
        tables.append(compacted_table)
        total_rows += compacted_table.num_rows
    pending_tables = [pq.read_table(p) for p in pending]
    tables.extend(pending_tables)
    total_rows += sum(t.num_rows for t in pending_tables)
    combined = pa.concat_tables(tables)
    expected_rows = sum(t.num_rows for t in tables)
    if combined.num_rows != expected_rows:  # pragma: no cover - concat 不丢行的护栏
        raise RuntimeError(
            f"compaction 行数对账失败: {combined.num_rows} != {expected_rows} ({part_dir})"
        )

    merged_after = list(merged_before) if merged_before is not None else []
    merged_after.extend(_part_identity(p) for p in pending)
    meta = dict(compacted_table.schema.metadata or {}) if compacted_table is not None else {}
    meta[_MERGED_PARTS_META_KEY] = json.dumps(
        merged_after, ensure_ascii=False, allow_nan=False
    ).encode("utf-8")
    combined = combined.replace_schema_metadata(meta)
    # 旧 part 会在下一步删除且是该批行的唯一其他副本；这里必须把 parquet
    # 内容同步到存储栈后再删除，缩小断电时 replace 后丢唯一副本的窗口。
    atomic_write_parquet(compacted, combined, durable=True)
    removed = 0
    import time

    for p in parts:
        # 残留 part（含指纹已并入但上轮没删掉的）逐个补删；Windows 并发
        # reader 持句柄即失败，短退避重试缩窗（幂等性由指纹保证，删不掉
        # 只影响小文件数量，不影响正确性）。
        for attempt in range(3):
            try:
                p.unlink()
                removed += 1
                break
            except OSError as exc:
                if attempt < 2:
                    time.sleep(0.2)
                    continue
                logger.warning("compaction 删旧 part 失败 %s: %s", p, exc)
    logger.info(
        "[compaction] %s: %d parts → 1 (%d rows)",
        part_dir,
        removed,
        combined.num_rows,
    )
    if pending:
        return {
            "part_dir": str(part_dir),
            "merged": removed,
            "rows": combined.num_rows,
            "tmp_cleaned": len(tmp_cleaned),
        }
    return {
        "part_dir": str(part_dir),
        "merged": removed,
        "rows": total_rows,
        "skipped": "no_new_parts_reentry_cleanup",
        "tmp_cleaned": len(tmp_cleaned),
    }


def expire_iceberg_snapshots(
    table: Any,
    *,
    retain_last: int | None = None,
    retention_days: float | None = None,
) -> dict[str, Any]:
    """Iceberg 快照过期（保留窗口 = 最近的 ``retain_last`` 个且 ``retention_days`` 天内）。

    pyiceberg ``expire_snapshots(older_than_ms, retain_last)``；0.11.1 与
    0.12.0 均有该 API（V-2 同族口径）。失败不抛（fail-safe：治理是旁路）。
    """
    import time

    retain_last = retain_last or _env_int(
        "MT_LAKEHOUSE_SNAPSHOT_RETAIN_LAST", DEFAULT_SNAPSHOT_RETAIN_LAST
    )
    retention_days = (
        retention_days
        if retention_days is not None
        else _env_float("MT_LAKEHOUSE_SNAPSHOT_RETENTION_DAYS", DEFAULT_SNAPSHOT_RETENTION_DAYS)
    )
    try:
        older_than_ms = int(retention_days * 86400 * 1000)
        summary = table.expire_snapshots(older_than_ms=older_than_ms, retain_last=retain_last)
        expired = getattr(summary, "snapshots_deleted", None)
        deleted_files = getattr(summary, "manifest_files_deleted", None)
        return {
            "ok": True,
            "snapshots_deleted": expired,
            "manifest_files_deleted": deleted_files,
        }
    except Exception as exc:
        logger.warning("expire_snapshots 失败 (non-fatal): %s", exc)
        return {"ok": False, "error": str(exc)}


def _iter_hive_date_dirs(quotes_root: Path, *, max_days_back: int = 7) -> Iterator[Path]:
    """近期分区的迭代器（compaction 只做**近期**分区）。

    原设计理由是「老分区 retention 会删」；**2026-10-06 用户裁决**（采集历史数据不得
    删除）后 ``sweep_quotes_retention`` 已关停删除（只观测不删），故该理由失效 ——
    老分区现在既不被删也不被 compaction 触达（已知后果，登记待裁决）。本函数范围
    未变（不擅自扩大 compaction 面）。
    """
    cutoff = datetime.now(tz=UTC).date() - timedelta(days=max_days_back)
    for sym_dir in sorted(p for p in quotes_root.iterdir() if p.is_dir()):
        for part in sym_dir.iterdir():
            if not part.is_dir() or not part.name.startswith("date="):
                continue
            try:
                d = date.fromisoformat(part.name.removeprefix("date="))
            except ValueError:
                logger.debug("分区目录名非 ISO 日期, 跳过: %s", part.name)
                continue
            if d >= cutoff:
                yield part


def run_daily_governance(
    *,
    today: date | None = None,
    max_days_back: int = 7,
) -> dict[str, Any]:
    """日终治理入口（run_batch afterclose 接线; fail-safe 旁路）。

    顺序：写侧总开关自检 → retention 观测（**已关停删除**, 只统计与留痕）
    → 近期分区 compaction → Iceberg 快照过期。
    """
    from my_trader_pkg.configs.iceberg_config import IcebergConfig

    today = today or datetime.now(tz=UTC).date()
    out: dict[str, Any] = {"enabled": False}
    if not IcebergConfig.enabled():
        out["skipped"] = "lakehouse_disabled"
        return out
    out["enabled"] = True

    # ① retention sweep（D-6: 从零调用方接为日终一环; quotes 录制开着才有意义）
    # **2026-10-06 用户裁决**后本环**只观测不删**（sweep_quotes_retention 内的
    # ``shutil.rmtree`` 已整体移除, 保留扫描/统计/留痕; 见 market/data_retention.py）。
    keep_days = _env_int("MT_LAKEHOUSE_QUOTES_KEEP_DAYS", 0)
    if keep_days > 0:
        from my_trader_pkg.lakehouse.sources.hive_source import hive_root

        from my_trader_pkg.market.data_retention import sweep_quotes_retention

        try:
            out["retention"] = sweep_quotes_retention(hive_root(), keep_days, today)
        except Exception as exc:
            logger.warning("retention sweep 失败 (non-fatal): %s", exc)
            out["retention"] = {"ok": False, "error": str(exc)}
    else:
        out["retention"] = {
            "skipped": "MT_LAKEHOUSE_QUOTES_KEEP_DAYS 未配置（retention_guard 另有告警）"
        }

    # ② hive 近期分区 compaction
    compactions: list[dict[str, Any]] = []
    compaction_errors: list[dict[str, str]] = []
    try:
        from my_trader_pkg.lakehouse.sources.hive_source import hive_root

        root = hive_root()
        if root.exists():
            for part in _iter_hive_date_dirs(Path(root), max_days_back=max_days_back):
                try:
                    compactions.append(compact_hive_date_partition(part))
                except Exception as exc:
                    # 单个坏 parquet（常见为 pyarrow.ArrowInvalid）不得毒化整轮；
                    # 记录分区后继续治理后续日期，下一轮再重试该分区。
                    logger.warning("hive 分区 compaction 失败 (non-fatal): %s: %s", part, exc)
                    compaction_errors.append({"part_dir": str(part), "error": str(exc)})
    except Exception as exc:
        logger.warning("hive compaction 失败 (non-fatal): %s", exc)
        out["compaction_error"] = str(exc)
    out["compaction"] = {
        "partitions_touched": sum(1 for c in compactions if c.get("merged")),
        "parts_merged": sum(int(c.get("merged") or 0) for c in compactions),
        "rows": sum(int(c.get("rows") or 0) for c in compactions),
    }
    if compaction_errors:
        out["compaction_errors"] = compaction_errors

    # ③ Iceberg 快照过期（catalog 不可用时按源降级）
    try:
        from my_trader_pkg.lakehouse.iceberg_catalog import get_catalog

        expired: dict[str, Any] = {}
        # namespace 走配置单源（与 router/registry 同口径），部署改 MT_LAKEHOUSE_NAMESPACE
        # 后此处不再枚举到空集而静默跳过治理。
        for ident in getattr(get_catalog(), "list_tables", lambda ns: [])(
            IcebergConfig.namespace()
        ):
            name = ident if isinstance(ident, str) else ".".join(str(p) for p in ident)
            expired[name] = expire_iceberg_snapshots(get_catalog().load_table(name))
        out["expire_snapshots"] = expired
    except Exception as exc:
        logger.info("Iceberg 快照过期跳过（catalog 不可用属按源降级）: %s", exc)
        out["expire_snapshots"] = {"skipped": str(exc)}

    return out


__all__ = [
    "COMPACTED_NAME",
    "compact_hive_date_partition",
    "expire_iceberg_snapshots",
    "run_daily_governance",
]
