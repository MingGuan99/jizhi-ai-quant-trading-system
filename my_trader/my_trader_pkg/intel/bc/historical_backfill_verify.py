"""bc 历史回补产物的只读复核入口（与生产入口分离，避免单文件过大）。

``verify_historical_product`` 复核已落地的 ``.historical.json``：规范文件未冒名、
身份字段与哈希、生产库未写、UI 只读入口可见，并附当日 ``bc_review`` 源日期核验。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import shutil
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from my_trader_pkg.intel.bc import pools as bc_pools
from my_trader_pkg.intel.bc.historical_backfill import (
    BC_HISTORICAL_NOTE,
    _sha256_file,
)
from my_trader_pkg.intel.config import IntelConfig


@dataclass(frozen=True, kw_only=True)
class _VerificationUiConfig(IntelConfig):
    verification_db: Path

    @property
    def db_path(self) -> Path:
        return self.verification_db


def _database_files(db_path: Path) -> tuple[Path, ...]:
    if db_path.with_name(db_path.name + "-journal").exists():
        raise OSError("生产库存在回滚日志，无法确认快照")
    wal = db_path.with_name(db_path.name + "-wal")
    return (db_path, wal) if wal.exists() else (db_path,)


def _copy_production_database(db_path: Path, scratch: Path) -> Path:
    """按原始字节复制稳定的库与 WAL，SQLite 只在临时目录重建 SHM。"""
    source_files = _database_files(db_path)
    source_digests = tuple(_sha256_file(source) for source in source_files)
    for source in source_files:
        shutil.copyfile(source, scratch / source.name)
    if (
        tuple(_sha256_file(scratch / source.name) for source in source_files) != source_digests
        or tuple(_sha256_file(source) for source in source_files) != source_digests
        or _database_files(db_path) != source_files
    ):
        raise OSError("取证期间生产库或 WAL 已变化，无法确认快照")
    return scratch / db_path.name


def _review_source_audit(cfg: Any, day: _dt.date) -> dict[str, Any]:
    """只读核验当日 ``bc_review_<day>.json`` 的源 primary 日期/过期（不删除历史文件）。

    旧样例（如 ``bc_review_20261113.json`` 的 ``source_primary`` 指向 11-04）会在
    复核时被标 ``stale=True`` + 源日期，避免把旧池 review 当成当日池证据。
    """
    from my_trader_pkg.intel.bc.review import review_source_status

    path = Path(cfg.bc_dir) / f"bc_review_{day:%Y%m%d}.json"
    if not path.is_file():
        return {"exists": False, "path": str(path)}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {"exists": True, "path": str(path), "read_error": repr(exc), "stale": None}
    document = payload if isinstance(payload, dict) else {}
    status = review_source_status(document, day)
    rows = document.get("rows")
    status.update(
        exists=True,
        path=str(path),
        review_date=document.get("date"),
        rows_n=len(rows) if isinstance(rows, list) else 0,
    )
    return status


def verify_historical_product(cfg: IntelConfig, day: _dt.date) -> dict[str, Any]:
    """只读复核已落地的历史回补产物（可供 UI/运维直接调用的证据命令）。

    校验当日规范文件缺席、封存身份字段与摘要一致、生产库无当日环境行，
    以及 UI 成员和目录入口都读到历史标记。数据库核验仅打开隔离副本。
    另附 ``review_source``：当日 ``bc_review`` 的源 primary 日期核验；旧 review
    过期只进 ``warnings``（不删除、不参与 ``ok``，产物自身结论独立成立）。
    """
    from my_trader_pkg.intel import pools_ui
    from my_trader_pkg.intel.store import IntelStore

    canonical = pools_ui.bc_pool_file_path(cfg, day)
    target = pools_ui.bc_historical_pool_file_path(cfg, day)
    review_source = _review_source_audit(cfg, day)
    warnings: list[str] = []
    if review_source.get("stale") is True:
        warnings.append(
            f"bc_review_{day:%Y%m%d}.json 的源 primary 为 "
            f"{review_source.get('source_primary_date') or '未知'}"
            f"（应有 {review_source.get('expected_source_date')}），"
            f"该 review 不是 {day.isoformat()} 池，勿当当日池使用（历史文件保留不删）"
        )
    result: dict[str, Any] = {
        "ok": False,
        "business_day": day.isoformat(),
        "canonical_path": str(canonical),
        "canonical_exists": canonical.is_file(),
        "product_path": str(target),
        "product_exists": target.is_file(),
        "review_source": review_source,
        "warnings": warnings,
    }
    if not result["product_exists"]:
        result["error"] = "历史回补产物不存在"
        return result
    if result["canonical_exists"]:
        result["error"] = "当日规范文件已存在，历史产物不可作为当日回退"
        return result
    try:
        raw = target.read_bytes()
        payload = json.loads(raw.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("载荷不是对象")
        entries = payload.get("entries")
        if not isinstance(entries, list) or any(
            not isinstance(entry, dict) or not isinstance(entry.get("final") or {}, dict)
            for entry in entries
        ):
            raise ValueError("成员或准入字段形态错误")
        env = payload.get("env") or {}
        reasons = payload.get("degrade_reasons") or []
        if not isinstance(env, dict) or not isinstance(reasons, list):
            raise ValueError("环境或降级字段形态错误")
        json.dumps(payload, allow_nan=False)
    except (OSError, ValueError) as exc:
        result["error"] = f"历史回补产物无法读取: {exc}"
        return result
    markers = {
        key: payload.get(key)
        for key in (
            "historical_backfill",
            "historical_available_at",
            "execution_blocked",
            "promotion_eligible",
            "run_kind",
            "run_id",
        )
    }
    raw_source_pack = payload.get("source_pack")
    source_pack = raw_source_pack if isinstance(raw_source_pack, dict) else {}
    result.update(
        product_sha256=hashlib.sha256(raw).hexdigest(),
        product_payload_hash=payload.get("payload_hash"),
        entries_n=len(entries),
        admitted_n=sum(1 for entry in entries if (entry.get("final") or {}).get("admitted")),
        degraded=bool(payload.get("degraded")),
        degrade_reasons=reasons,
        env={key: env.get(key) for key in ("stage", "env_coeff", "fusing_state")},
        markers=markers,
        source_pack={
            key: source_pack.get(key)
            for key in ("pack_id", "sha256", "file_sha256", "business_day", "stock_daily_sha256")
        },
        payload_hash_ok=payload.get("payload_hash") == bc_pools.payload_hash(entries),
        contract_ok=(
            payload.get("historical_backfill") is True
            and payload.get("execution_blocked") is True
            and payload.get("promotion_eligible") is False
            and payload.get("run_kind") == "backfill"
            and bool(str(payload.get("historical_available_at") or ""))
            and bool(str(payload.get("run_id") or ""))
            and bool(str(source_pack.get("sha256") or ""))
        ),
    )
    try:
        with TemporaryDirectory(prefix="bc-historical-verify-") as scratch:
            snapshot = _copy_production_database(cfg.db_path.resolve(), Path(scratch))
            with IntelStore.open_read_only(snapshot) as store:
                result["production_db"] = {
                    "st_env_11_13_present": bool(store.st_env_by_date(day.isoformat())),
                    "bc_env_11_13_present": bool(store.bc_env_by_date(day)),
                }
            # 规范文件若在核验期间出现，UI 也只能打开同一隔离库核验生产投影。
            view = _VerificationUiConfig(data_dir=cfg.data_dir, verification_db=snapshot)
            loaded = pools_ui.load_members("bc.scan", day, cfg=view)
            catalog_node = pools_ui.load_catalog_node("bc.scan", day, cfg=view)
    except (OSError, sqlite3.Error) as exc:
        result["error"] = f"生产库证据无法核验: {exc}"
        return result
    node = loaded["node"]
    result["ui"] = {
        "read_path": node.get("source_path"),
        "members_n": len(loaded["members"]),
        "note": node.get("note"),
        "historical_backfill": loaded["meta"].get("historical_backfill"),
        "execution_blocked": loaded["meta"].get("execution_blocked"),
        "run_id": loaded["meta"].get("run_id"),
    }
    result["ui_catalog"] = {
        "count": catalog_node.get("count"),
        "admitted_n": catalog_node.get("admitted_n"),
        "note": catalog_node.get("note"),
        "source_path": catalog_node.get("source_path"),
    }
    result["ui_ok"] = (
        result["ui"]["note"] == BC_HISTORICAL_NOTE
        and result["ui"]["members_n"] == len(entries)
        and result["ui_catalog"]["note"] == BC_HISTORICAL_NOTE
    )
    result["ok"] = bool(
        not result["canonical_exists"]
        and result["contract_ok"]
        and result["payload_hash_ok"]
        and result["ui_ok"]
        and not result["production_db"]["st_env_11_13_present"]
        and not result["production_db"]["bc_env_11_13_present"]
    )
    return result
