"""私有行情库导入/增量/核查入口。仅数据操作，不发单，不自解析 DAT。"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import logging
import math
import os
import re
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_text
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.proc_util import current_process_id
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.lakehouse.daily_history import ensure_table, normalize, write_batch
from my_trader_pkg.lakehouse.daily_history_quality import audit_table, valid_date
from my_trader_pkg.lakehouse.iceberg_catalog import IcebergCatalogConfig, get_catalog


DEFAULT_BATCH_TIMEOUT_S = 1800.0
IMPORT_BATCH_TIMEOUT_ENV = "MT_LAKEHOUSE_IMPORT_BATCH_TIMEOUT_S"
DEFAULT_STALE_RUN_S = 900.0
IMPORT_STALE_RUN_ENV = "MT_LAKEHOUSE_IMPORT_STALE_RUN_S"
_BATCH_INPUT_SHA = re.compile(r"[0-9a-f]{64}\Z")
logger = logging.getLogger(__name__)


class ImportBatchTimeout(TimeoutError):
    """单批导入超时；调用方必须阻断发布。"""


class _BatchWatchdog:
    """在同步 Iceberg 事务期间刷新收据，并在期限到达时先落失败状态。

    ``write_batch`` 不能被安全地从另一个线程强行终止；看门狗只负责原子落盘
    当前批和超时事实，事务本身仍由持锁的导入线程完成。调用方在看门狗停止后
    再写入批结果，故不会出现两个写者并行提交或覆盖收据的情况。
    """

    def __init__(
        self,
        *,
        timeout_s: float,
        on_heartbeat: Any,
        on_timeout: Any,
    ) -> None:
        self._timeout_s = timeout_s
        self._on_heartbeat = on_heartbeat
        self._on_timeout = on_timeout
        self._stop = threading.Event()
        self._timed_out = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def timed_out(self) -> bool:
        return self._timed_out.is_set()

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("批看门狗不可重复启动")
        self._thread = threading.Thread(
            target=self._run,
            name="daily-history-batch-watchdog",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> bool:
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join()
        return self.timed_out

    def _run(self) -> None:
        # 默认最多 30 秒刷新一次；极短测试/运维阈值仍在 deadline 处立即落超时。
        heartbeat_interval = min(30.0, max(0.1, self._timeout_s / 4.0))
        deadline = time.monotonic() + self._timeout_s
        next_heartbeat = time.monotonic() + heartbeat_interval
        while not self._stop.is_set():
            now = time.monotonic()
            if not self._timed_out.is_set() and now >= deadline:
                self._timed_out.set()
                self._on_timeout(now - (deadline - self._timeout_s))
                return
            if now >= next_heartbeat:
                self._on_heartbeat()
                next_heartbeat = now + heartbeat_interval
            wait_s = min(deadline - now, next_heartbeat - now)
            self._stop.wait(max(0.0, wait_s))


def _batch_timeout_seconds(value: float | None) -> float:
    """解析单批超时；非法值 fail-closed，不允许用 0 关闭守卫。"""
    raw = env_str_raw(IMPORT_BATCH_TIMEOUT_ENV) if value is None else value
    if value is None and IMPORT_BATCH_TIMEOUT_ENV not in os.environ:
        return DEFAULT_BATCH_TIMEOUT_S
    try:
        timeout = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{IMPORT_BATCH_TIMEOUT_ENV} 必须是正数") from exc
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"{IMPORT_BATCH_TIMEOUT_ENV} 必须是正数")
    return timeout


def _stale_run_seconds(value: float | None) -> float:
    """解析未完成收据的过期阈值；非法值 fail-closed。"""
    raw = env_str_raw(IMPORT_STALE_RUN_ENV) if value is None else value
    if value is None and IMPORT_STALE_RUN_ENV not in os.environ:
        return DEFAULT_STALE_RUN_S
    try:
        threshold = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{IMPORT_STALE_RUN_ENV} 必须是正数") from exc
    if not math.isfinite(threshold) or threshold <= 0:
        raise ValueError(f"{IMPORT_STALE_RUN_ENV} 必须是正数")
    return threshold


def _receipt_activity_epoch(path: Path, payload: dict[str, Any]) -> float:
    """取收据最近活动时点；旧收据无字段时退回文件 mtime。"""
    for key in ("last_activity_at", "recovered_at", "started_at", "process_started_at"):
        value = payload.get(key)
        if not isinstance(value, str):
            continue
        try:
            parsed = dt.datetime.fromisoformat(value)
        except ValueError:
            logger.debug("收据活动时间字段无效: %s %s", path, key, exc_info=True)
            continue
        if parsed.tzinfo is not None:
            return parsed.timestamp()
    run_id = payload.get("run_id")
    if isinstance(run_id, str):
        try:
            return (
                dt.datetime.strptime(run_id[:15], "%Y%m%d-%H%M%S").replace(tzinfo=CN_TZ).timestamp()
            )
        except ValueError:
            logger.debug("收据 run_id 不含合法时间: %s", path, exc_info=True)
    try:
        return path.stat().st_mtime
    except OSError:
        logger.debug("无法读取收据活动时间，拒绝推定过期: %s", path, exc_info=True)
        raise


def _supersede_receipt(
    path: Path,
    payload: dict[str, Any],
    *,
    reason: str,
    superseded_by: Path | None = None,
) -> None:
    """保留原 JSON 后 durable 标记为失败/已取代，禁止旧收据再次被选中。"""
    original = path.with_name(path.name + ".superseded-original")
    if not original.exists():
        atomic_write_text(original, path.read_text(encoding="utf-8"), durable=True)
    updated = dict(payload)
    updated.update(
        status="FAILED_PARTIAL",
        error=f"未完成导入已取代: {reason}",
        superseded=True,
        superseded_reason=reason,
        superseded_original=str(original),
    )
    if superseded_by is not None:
        updated["superseded_by"] = str(superseded_by)
    atomic_write_json(path, updated, durable=True)


def _process_create_time(pid: int) -> float | None | Unknown:
    """读取 PID 创建时刻；进程不存在返回 None，探测异常按未知处理。"""
    try:
        import psutil
    except ImportError as exc:
        return Unknown(f"进程判活依赖不可用: {exc}")
    created: float | None
    try:
        created = float(psutil.Process(pid).create_time())
    except psutil.NoSuchProcess:
        # NoSuchProcess 是确认不存在，与无法读取进程信息的未知态分开。
        created = None
    except Exception as exc:
        return Unknown(f"读取进程 {pid} 创建时刻失败: {exc}")
    return created


def _receipt_process_alive(payload: dict[str, Any]) -> bool | Unknown:
    """以 process_id + started_at 双证判活；未知态证据不足，不能回收。"""
    try:
        pid = int(payload["process_id"])
        identity_time = (
            payload["process_started_at"]
            if "process_started_at" in payload
            else payload["started_at"]
        )
        started = dt.datetime.fromisoformat(str(identity_time))
        if started.tzinfo is None:
            return Unknown("收据进程创建时间缺少时区，禁止按宿主时区判活")
        started_at = started.timestamp()
    except (KeyError, TypeError, ValueError) as exc:
        return Unknown(f"收据进程身份无效: {exc}")
    created = _process_create_time(pid)
    if is_unknown(created):
        return created
    if created is None:
        return False
    if not math.isfinite(created):
        return Unknown("进程创建时间不是有限值，禁止回收")
    return abs(created - started_at) <= 2.0


def _valid_completed_batches(
    payload: dict[str, Any], *, exports: list[dict[str, Any]] | None = None, table: Any = None
) -> int:
    """核验提交证据；实际复用还须绑定本次输入及本表当前历史。"""

    completed = payload.get("completed_batches")
    batches = payload.get("batches")
    if (
        type(completed) is not int
        or completed <= 0
        or not isinstance(batches, list)
        or len(batches) < completed
    ):
        return 0
    inputs = {item["sha256"] for item in exports} if exports is not None else None
    history = {}
    if table is not None:
        snapshot = table.current_snapshot()
        while snapshot is not None:
            history[snapshot.snapshot_id] = snapshot
            snapshot = (
                table.snapshot_by_id(snapshot.parent_snapshot_id)
                if snapshot.parent_snapshot_id
                else None
            )
    seen: set[str] = set()
    for item in batches[:completed]:
        if not isinstance(item, dict):
            return 0
        input_sha = item.get("input")
        if not isinstance(input_sha, str) or not _BATCH_INPUT_SHA.fullmatch(input_sha):
            return 0
        if input_sha in seen or (inputs is not None and input_sha not in inputs):
            return 0
        seen.add(input_sha)
        snapshot_id = item.get("snapshot_id")
        if type(snapshot_id) is not int or snapshot_id <= 0:
            return 0
        for key in ("inserted", "updated"):
            value = item.get(key)
            if type(value) is not int or value < 0:
                return 0
        if table is not None:
            snapshot = history.get(snapshot_id)
            if snapshot is None or snapshot.summary is None:
                return 0
            properties = snapshot.summary.additional_properties
            if any(
                properties.get(key) != value
                for key, value in {
                    "input-sha256": input_sha,
                    "run-id": item.get("committed_by_run_id", payload.get("run_id")),
                    "source": "xtquant",
                    "fill-data": "false",
                    "price-basis": "none",
                }.items()
            ):
                return 0
    return completed


def _reap_running_receipts(receipts: Path) -> list[Path]:
    """在已持有全局写锁时回收无进度且双证判死的 RUNNING 收据，并写 stage receipt。"""
    reaped: list[Path] = []
    for path in sorted(receipts.glob("*.json")):
        try:
            payload = load(path)
        except (OSError, ValueError, TypeError):
            logger.debug("读取日线收据失败，拒绝忽略可能的未完成导入: %s", path, exc_info=True)
            raise
        if payload.get("status") != "RUNNING":
            continue
        alive = _receipt_process_alive(payload)
        if alive is not False:
            continue
        completed = _valid_completed_batches(payload)
        if completed > 0:
            # 有进度的收据由同源恢复选择器续跑，避免回收后从零开始。
            continue
        stage = receipts / f"{payload.get('run_id', path.stem)}-reaper-stage.json"
        atomic_write_json(
            stage,
            {
                "schema_version": 1,
                "stage": "daily-history-reaper",
                "status": "FAILED_PARTIAL",
                "reason": "STALE",
                "run_id": payload.get("run_id"),
                "receipt": str(path),
                "observed_at": dt.datetime.now(CN_TZ).isoformat(),
            },
            durable=True,
        )
        _supersede_receipt(path, payload, reason="STALE")
        updated = load(path)
        updated["stage_receipt"] = str(stage)
        atomic_write_json(path, updated, durable=True)
        reaped.append(path)
    return reaped


def _load_recoverable_receipt(
    receipts: Path,
    *,
    manifest_path: Path,
    source_sha256: str,
    stale_after_s: float = DEFAULT_STALE_RUN_S,
    exports: list[dict[str, Any]] | None = None,
    table: Any = None,
) -> tuple[Path, dict[str, Any]] | None:
    """持有库锁后选择同源 checkpoint；失败终态收据只读，留给新 run 继承。"""
    _reap_running_receipts(receipts)
    candidates: list[tuple[Path, dict[str, Any]]] = []
    now = time.time()
    for path in sorted(receipts.glob("*.json")):
        try:
            payload = load(path)
        except (OSError, ValueError, TypeError):
            logger.debug("读取待恢复日线收据失败: %s", path, exc_info=True)
            raise
        status = payload.get("status")
        if status not in {"RUNNING", "FAILED_PARTIAL"} or payload.get("superseded"):
            continue
        if status == "FAILED_PARTIAL":
            if (
                payload.get("source_sha256") == source_sha256
                and exports is not None
                and table is not None
                and _valid_completed_batches(payload, exports=exports, table=table)
            ):
                candidates.append((path, payload))
            continue
        age_s = max(0.0, now - _receipt_activity_epoch(path, payload))
        source = payload.get("source_manifest")
        if source is None:
            raise ValueError(f"存在缺少源清单的未完成收据: {path.name}")
        # 路径仅记录来源；内容摘要相同的清单别名仍是同一输入。
        same_source = payload.get("source_sha256") == source_sha256
        if age_s > stale_after_s and not same_source:
            _supersede_receipt(path, payload, reason="STALE")
            continue
        if not same_source:
            raise ValueError(f"存在其他未完成日线导入，拒绝并行恢复: {path.name}")
        completed_batches = _valid_completed_batches(payload)
        if age_s > stale_after_s and completed_batches <= 0:
            _supersede_receipt(path, payload, reason="STALE")
            continue
        if exports is not None and not _valid_completed_batches(
            payload, exports=exports, table=table
        ):
            continue
        candidates.append((path, payload))
    if not candidates:
        return None
    candidates.sort(
        key=lambda item: (
            _valid_completed_batches(item[1]),
            _receipt_activity_epoch(item[0], item[1]),
            item[0].name,
        ),
        reverse=True,
    )
    path, payload = candidates[0]
    for duplicate_path, duplicate_payload in candidates[1:]:
        if duplicate_payload.get("status") == "FAILED_PARTIAL":
            continue
        _supersede_receipt(
            duplicate_path,
            duplicate_payload,
            reason="DUPLICATE_SOURCE",
            superseded_by=path,
        )
    if payload.get("status") == "FAILED_PARTIAL":
        return path, payload
    payload["recovery_count"] = int(payload.get("recovery_count", 0)) + 1
    payload["recovered_at"] = dt.datetime.now(CN_TZ).isoformat()
    payload["process_id"] = current_process_id()
    # PID 接管后清掉旧进程的身份；探测未知时不得沿用旧创建时刻。
    payload["process_started_at"] = None
    process_started = _process_create_time(payload["process_id"])
    if (
        not is_unknown(process_started)
        and process_started is not None
        and math.isfinite(process_started)
    ):
        payload["process_started_at"] = (
            dt.datetime.fromtimestamp(process_started, tz=dt.UTC).astimezone(CN_TZ).isoformat()
        )
    return path, payload


def digest(path: Path) -> str:
    """内容身份，供输入预检、快照来源和断点恢复共用。"""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def stock_symbols(universe: dict[str, Any]) -> list[str]:
    """京市官方 A 股清单附带的两个指数单列，禁止混入股票分母。"""
    return sorted(set(universe["symbols"]) - {"899050.BJ", "899601.BJ"})


def _publish_reference(home: Path, receipt_path: Path, table: Any) -> dict[str, str]:
    """持原日线写锁，在成功收据落盘后发布本轮固定引用；不选择 latest。"""
    from my_trader_pkg.lakehouse._windows_fileio import WindowsCompatPyArrowFileIO

    receipt = load(receipt_path)
    snapshot = str(receipt["snapshot_id"])
    if receipt["status"] != "IMPORTED" or not snapshot.isdecimal() or int(snapshot) <= 0:
        raise ValueError("未完成导入不能发布可用日线引用")
    scheme, authority, location = WindowsCompatPyArrowFileIO.parse_location(table.metadata_location)
    if scheme != "file" or authority:
        raise ValueError("当前日线引用必须使用本地湖仓元数据")
    paths = {"table_metadata": Path(location).resolve(), "import_receipt": receipt_path}
    for key, suffix in (
        ("official_stock_list", "universe"),
        ("metadata", "metadata"),
        ("official_calendar", "calendars"),
    ):
        paths[key] = receipt_path.with_name(f"{receipt['run_id']}-{suffix}.json")
    observed = dt.datetime.fromisoformat(receipt["source_observed_at"])
    for key in ("official_stock_list", "metadata", "official_calendar"):
        captured = dt.datetime.fromisoformat(load(paths[key])["captured_at"])
        if (
            captured.tzinfo is None
            or captured > observed
            or captured.astimezone(CN_TZ).date() != observed.astimezone(CN_TZ).date()
        ):
            raise ValueError("官方辅助输入与本轮观察时点不一致，拒绝发布日线引用")
    stocks = load(paths["official_stock_list"])
    if stocks.get("primary_sector") != "沪深A股" or not stocks.get("primary"):
        raise ValueError("官方沪深清单缺失，不能从全市场 symbols 猜造日线消费清单")
    pack = {
        "schema_version": 1,
        "table": "hx.stock_daily",
        "snapshot_id": snapshot,
        **{key: {"path": str(path), "sha256": digest(path)} for key, path in paths.items()},
    }
    target = home / "daily-history-runs" / f"{receipt['run_id']}-reference.json"
    atomic_write_json(target, pack, durable=True)
    return {"daily_market_input": str(target), "daily_market_sha256": digest(target)}


def import_run(
    home: Path,
    run_dir: Path,
    *,
    phase: str = "after",
    batch_timeout_s: float | None = None,
    stale_run_s: float | None = None,
) -> dict[str, Any]:
    """由独立进程持写锁导入；批超时后确认整树退出才报告已回收。"""
    from my_trader_pkg.lakehouse.daily_history_worker import supervise_import

    return supervise_import(
        home,
        run_dir,
        phase=phase,
        batch_timeout_s=_batch_timeout_seconds(batch_timeout_s),
        stale_run_s=_stale_run_seconds(stale_run_s),
    )


def _import_run_worker(
    home: Path,
    run_dir: Path,
    *,
    phase: str = "after",
    batch_timeout_s: float | None = None,
    stale_run_s: float | None = None,
    progress: Callable[[Path, str, dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """导入已校验 SDK 封存帧；失败留下部分提交的真实收据，重跑幂等。

    ``batch_timeout_s`` 是单批 fail-closed 期限。同步 ``write_batch`` 不能被安全
    强行打断，因此看门狗会在事务仍执行时刷新 ``last_activity_at``，并先原子落盘
    ``FAILED_PARTIAL``/超时事实；事务返回后由持锁线程补齐真实提交结果再停止后续批次。
    """
    import pandas as pd

    home = home.resolve()
    run_dir = run_dir.resolve()
    timeout_s = _batch_timeout_seconds(batch_timeout_s)
    stale_after_s = _stale_run_seconds(stale_run_s)
    manifest_path = run_dir / f"{phase}-frames-manifest.json"
    manifest_raw = manifest_path.read_bytes()
    manifest = json.loads(manifest_raw)
    manifest_sha256 = hashlib.sha256(manifest_raw).hexdigest()
    source = load(run_dir / "input-manifest.json")
    quality = load(run_dir / f"{phase}-stock-day-gaps.json")
    universe = load(run_dir / "official-universe.json")
    metadata = load(run_dir / "official-metadata.json")
    calendars = load(run_dir / "official-calendars.json")
    cutoff = valid_date(source["cutoff"])
    if cutoff is None or cutoff > dt.datetime.now(CN_TZ).date():
        raise ValueError("无效或未来截止日")
    if (
        manifest["component_status"] != "NORMAL_RETURN"
        or quality["fill_data"] is not False
        or quality["read_errors"]
    ):
        raise ValueError("源读取失败或未明确禁止填充，不接受导入")
    if metadata.get("errors"):
        raise ValueError("元信息读取错误未处理")
    if ("fill_data" in source and source["fill_data"] is not False) or (
        "dividend_type" in source and source["dividend_type"] != "none"
    ):
        raise ValueError("输入清单声明填充或复权，不接受导入")
    exports = manifest["exports"]
    if not exports:
        raise ValueError("没有真实帧")
    # 缺口优先捕获必须把规划选择与实际导出标的绑定，防止导入入口误吃全量帧。
    if source.get("mode") == "GAP_FIRST":
        selection = source.get("selection")
        selected = selection.get("download_symbols") if isinstance(selection, dict) else None
        captured = manifest.get("capture_symbols")
        if not isinstance(selected, list) or not isinstance(captured, list):
            raise ValueError("缺口优先捕获缺少 selection/capture_symbols 收据")
        if not set(map(str, selected)).issubset(set(map(str, captured))):
            raise ValueError("下载缺口选择与实际导出标的不一致，拒绝导入")
        if manifest.get("capture_mode") != "GAP_FIRST":
            raise ValueError("缺口优先捕获模式标记不一致，拒绝导入")
    for item in exports:
        path = Path(item["path"]).resolve()
        if not path.is_relative_to(run_dir) or digest(path) != item["sha256"]:
            raise ValueError(f"封存帧不在原目录或哈希不符: {path}")
    observed = max(dt.datetime.fromisoformat(x["captured_at"]) for x in exports)
    if observed.tzinfo is None:
        raise ValueError("源观测时点必须带时区")
    symbols = stock_symbols(universe)
    home.mkdir(parents=True, exist_ok=True)
    receipts = home / "daily-history-runs"
    receipts.mkdir(exist_ok=True)
    run_id = dt.datetime.now(CN_TZ).strftime("%Y%m%d-%H%M%S-") + uuid4().hex[:8]
    receipt_path = receipts / f"{run_id}.json"
    receipt: dict[str, Any] = {
        "run_id": run_id,
        "status": "RUNNING",
        "source_manifest": str(manifest_path),
        "source_sha256": manifest_sha256,
        "source_observed_at": observed.isoformat(),
        "cutoff": cutoff.isoformat(),
        "inserted": 0,
        "updated": 0,
        "batches": [],
        "fill_data": False,
        "price_basis": "none",
        "historical_available_at": "UNKNOWN",
        "expected_batches": len(exports),
        "completed_batches": 0,
        "process_id": current_process_id(),
        "process_started_at": None,
        "started_at": dt.datetime.now(CN_TZ).isoformat(),
        "last_activity_at": dt.datetime.now(CN_TZ).isoformat(),
        "batch_timeout_seconds": timeout_s,
        "stale_run_seconds": stale_after_s,
    }
    process_started = _process_create_time(receipt["process_id"])
    if (
        not is_unknown(process_started)
        and process_started is not None
        and math.isfinite(process_started)
    ):
        receipt["process_started_at"] = (
            dt.datetime.fromtimestamp(process_started, tz=dt.UTC).astimezone(CN_TZ).isoformat()
        )
    # 缺口优先捕获的选择原因、下载窗口与降级标记随收据落盘，供事后核验。
    for key in ("mode", "capture_run_id", "watermark", "selection", "download_window", "degraded"):
        if key in source:
            receipt[key] = source[key]
    with exclusive_file_lock(home / ".stock-daily.lock", blocking=False):
        if digest(manifest_path) != manifest_sha256:
            raise ValueError("封存清单在等待库锁时变化，拒绝复用断点")
        watermark_path = home / "stock-daily-watermark.json"
        if watermark_path.exists():
            watermark = load(watermark_path)
            if observed < dt.datetime.fromisoformat(watermark["source_observed_at"]):
                raise ValueError("拒绝旧观测覆盖较新行情；请使用最新 SDK 捕获")
        catalog = get_catalog(
            IcebergCatalogConfig(
                catalog_uri=f"sqlite:///{(home / 'catalog.db').as_posix()}",
                warehouse=(home / "warehouse").as_posix(),
            )
        )
        table = ensure_table(catalog, "hx")
        recovered = _load_recoverable_receipt(
            receipts,
            manifest_path=manifest_path,
            source_sha256=receipt["source_sha256"],
            stale_after_s=stale_after_s,
            exports=exports,
            table=table,
        )
        before = table.current_snapshot()
        receipt["before_snapshot_id"] = before.snapshot_id if before else None
        if recovered is not None:
            recovered_path, checkpoint = recovered
            if checkpoint["status"] == "FAILED_PARTIAL":
                completed = _valid_completed_batches(checkpoint, exports=exports, table=table)
                receipt.update(
                    retry_of_run_id=checkpoint["run_id"],
                    retry_of_receipt=str(recovered_path),
                    retry_of_sha256=digest(recovered_path),
                    batches=[
                        {"committed_by_run_id": checkpoint["run_id"], **batch}
                        for batch in checkpoint["batches"][:completed]
                    ],
                    completed_batches=completed,
                    recovery_count=int(checkpoint.get("recovery_count", 0)) + 1,
                )
            else:
                receipt_path, receipt = recovered
            run_id = str(receipt["run_id"])
            receipt["expected_batches"] = len(exports)
            receipt["batch_timeout_seconds"] = timeout_s
            receipt["stale_run_seconds"] = stale_after_s
            receipt["last_activity_at"] = dt.datetime.now(CN_TZ).isoformat()
            completed_inputs = {
                str(batch["input"])
                for batch in receipt.get("batches", [])
                if isinstance(batch, dict) and batch.get("input")
            }
        else:
            completed_inputs = set()
        atomic_write_json(receipt_path, receipt, durable=True)
        if progress is not None:
            progress(receipt_path, "ready", receipt)

        receipt_lock = threading.RLock()

        def persist_receipt() -> None:
            # 看门狗和导入线程共用一把进程内锁；atomic_write_json 本身保证读者
            # 看到完整 JSON，锁再保证不会把较新的批结果回写成旧快照。
            with receipt_lock:
                atomic_write_json(receipt_path, receipt, durable=True)

        try:
            # 在首个 Iceberg 提交之前持久化防回退线；写失败时不允许写任何行情。
            # 后续提交或收据失败均保留此线，同源重试仍可幂等恢复。
            atomic_write_json(
                watermark_path,
                {
                    "source_observed_at": observed.isoformat(),
                    "cutoff": cutoff.isoformat(),
                    "run_id": run_id,
                    "status": "PARTIAL",
                },
                durable=True,
            )
            for i, item in enumerate(exports):
                if item["sha256"] in completed_inputs:
                    receipt["completed_batches"] = len(receipt.get("batches", []))
                    print(
                        json.dumps(
                            {
                                "stage": "import",
                                "batch": i + 1,
                                "total": len(exports),
                                "status": "RECOVERED",
                            },
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                        flush=True,
                    )
                    continue
                batch_started = time.monotonic()
                batch_number = i + 1
                batch_started_at = dt.datetime.now(CN_TZ).isoformat()
                receipt.update(
                    {
                        "current_batch": batch_number,
                        "current_input": item["sha256"],
                        "batch_state": "RUNNING",
                        "batch_started_at": batch_started_at,
                        "last_activity_at": batch_started_at,
                    }
                )
                persist_receipt()
                if progress is not None:
                    progress(receipt_path, "batch", receipt)

                def on_heartbeat() -> None:
                    now = dt.datetime.now(CN_TZ).isoformat()
                    with receipt_lock:
                        receipt["last_activity_at"] = now
                        receipt["heartbeat_at"] = now
                        atomic_write_json(receipt_path, receipt, durable=True)

                def ensure_timeout_stage(elapsed_s: float, batch_number: int) -> Path:
                    """为所有超时出口补齐阶段收据，避免主收据引用空证据。"""

                    observed_at = dt.datetime.now(CN_TZ).isoformat()
                    stage_path = receipts / f"{run_id}-timeout-stage.json"
                    if not stage_path.exists():
                        atomic_write_json(
                            stage_path,
                            {
                                "schema_version": 1,
                                "stage": "daily-history-timeout",
                                "status": "FAILED_PARTIAL",
                                "reason": "TIMEOUT",
                                "run_id": run_id,
                                "batch": batch_number,
                                "elapsed_seconds": elapsed_s,
                                "timeout_seconds": timeout_s,
                                "observed_at": observed_at,
                                "process_id": receipt.get("process_id"),
                                "completed_batches": len(receipt.get("batches", [])),
                                "updated": receipt.get("updated", 0),
                            },
                            durable=True,
                        )
                    receipt["stage_receipt"] = str(stage_path)
                    return stage_path

                def on_timeout(elapsed_s: float, batch_number: int = batch_number) -> None:
                    observed_at = dt.datetime.now(CN_TZ).isoformat()
                    message = (
                        f"第{batch_number}批导入已执行 {elapsed_s:.3f}s，超过 {timeout_s:g}s；"
                        "当前事务仍在收尾，已阻断后续批次"
                    )
                    with receipt_lock:
                        stage_path = ensure_timeout_stage(elapsed_s, batch_number)
                        receipt.update(
                            {
                                "status": "FAILED_PARTIAL",
                                "batch_state": "TIMEOUT",
                                "error": message,
                                "timed_out_batch": batch_number,
                                "timeout_seconds": timeout_s,
                                "timeout_observed_at": observed_at,
                                "last_activity_at": observed_at,
                                "stage_receipt": str(stage_path),
                            }
                        )
                        atomic_write_json(receipt_path, receipt, durable=True)

                watchdog = _BatchWatchdog(
                    timeout_s=timeout_s,
                    on_heartbeat=on_heartbeat,
                    on_timeout=on_timeout,
                )
                timed_out = False
                path = Path(item["path"])
                try:
                    # 写前再次核哈希；防预检与实际消费间文件被替换。
                    raw = path.read_bytes()
                    if hashlib.sha256(raw).hexdigest() != item["sha256"]:
                        raise ValueError("封存帧在读取时变化")
                    import io

                    frame = pd.read_parquet(io.BytesIO(raw))
                    if len(frame) != item["rows"]:
                        raise ValueError("封存帧行数不符")
                    data = normalize(frame, symbols=set(symbols), cutoff=cutoff)
                    evidence = {
                        "source": "xtquant",
                        "input-sha256": item["sha256"],
                        "run-id": run_id,
                        "fill-data": "false",
                        "price-basis": "none",
                    }
                    watchdog.start()
                    result = write_batch(table, data, evidence=evidence)
                finally:
                    timed_out = watchdog.stop()
                snapshot = table.current_snapshot()
                receipt["inserted"] += result["inserted"]
                receipt["updated"] += result["updated"]
                receipt["batches"].append(
                    {
                        "input": item["sha256"],
                        "committed_by_run_id": run_id,
                        **result,
                        "snapshot_id": snapshot.snapshot_id if snapshot else None,
                    }
                )
                receipt["completed_batches"] = len(receipt["batches"])
                completed_inputs.add(str(item["sha256"]))
                receipt["last_activity_at"] = dt.datetime.now(CN_TZ).isoformat()
                receipt["batch_state"] = "COMMITTED"
                persist_receipt()
                elapsed_s = time.monotonic() - batch_started
                if timed_out or elapsed_s > timeout_s:
                    with receipt_lock:
                        stage_path = ensure_timeout_stage(elapsed_s, i + 1)
                        receipt["stage_receipt"] = str(stage_path)
                    receipt.update(
                        status="FAILED_PARTIAL",
                        batch_state="COMMITTED",
                        error=(
                            f"第{i + 1}批导入耗时 {elapsed_s:.3f}s 超过 {timeout_s:g}s；"
                            "当前批已完成，后续批次未执行"
                        ),
                        timed_out_batch=i + 1,
                        timeout_seconds=timeout_s,
                    )
                    persist_receipt()
                    raise ImportBatchTimeout(receipt["error"])
                print(
                    json.dumps(
                        {"stage": "import", "batch": i + 1, "total": len(exports), **result},
                        allow_nan=False,
                    ),
                    flush=True,
                )
            if progress is not None:
                progress(receipt_path, "audit", receipt)
            audit = audit_table(
                table,
                symbols=symbols,
                metadata=metadata["data"],
                calendars=calendars["data"],
                cutoff=cutoff,
            )
            audit_path = receipts / f"{run_id}-gaps.json"
            atomic_write_json(audit_path, audit, durable=True)
            for name in ["metadata", "calendars", "universe"]:
                # 原元信息含供应方 NaN 字段；保留原件，不能擅自填零或伪装成合法数值。
                original = run_dir / f"official-{name}.json"
                atomic_write_text(
                    receipts / f"{run_id}-{name}.json",
                    original.read_text(encoding="utf-8"),
                    durable=True,
                )
            receipt.update(
                status="IMPORTED",
                quality_status=audit["status"],
                rows=audit["rows"],
                snapshot_id=audit["snapshot_id"],
                gap_report=str(audit_path),
                gap_report_sha256=digest(audit_path),
                unexplained_calendar_gaps=audit["unexplained_calendar_gaps"],
            )
            atomic_write_json(
                watermark_path,
                {
                    "source_observed_at": observed.isoformat(),
                    "cutoff": cutoff.isoformat(),
                    "run_id": run_id,
                    "status": "IMPORTED",
                },
                durable=True,
            )
        except (Exception, KeyboardInterrupt) as exc:
            receipt.update(status="FAILED_PARTIAL", error=repr(exc))
            raise
        finally:
            atomic_write_json(receipt_path, receipt, durable=True)
        if progress is not None:
            progress(receipt_path, "publish", receipt)
        reference = _publish_reference(home, receipt_path, table)
    return {**receipt, "receipt": str(receipt_path), **reference}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path, required=True, help="现有 lakehouse 目录")
    parser.add_argument("--run-dir", type=Path, help="已封存 SDK run，导入全部窗口")
    parser.add_argument("--sync", action="store_true", help="SDK 增量捕获后导入并全库核查")
    parser.add_argument("--port", type=int, default=58610)
    parser.add_argument("--full-history", action="store_true", help="增量捕获改为全历史复核")
    parser.add_argument(
        "--batch-timeout-s",
        type=float,
        default=None,
        help=f"单批超时秒数（默认读取 {IMPORT_BATCH_TIMEOUT_ENV} 或 {DEFAULT_BATCH_TIMEOUT_S:g}）",
    )
    parser.add_argument(
        "--stale-run-s",
        type=float,
        default=None,
        help=f"未完成收据过期秒数（默认读取 {IMPORT_STALE_RUN_ENV} 或 {DEFAULT_STALE_RUN_S:g}）",
    )
    args = parser.parse_args()
    if args.sync == bool(args.run_dir):
        parser.error("--sync 与 --run-dir 必须且只能指定一种")
    if args.sync:
        from my_trader_pkg.lakehouse.daily_history_sync import capture_increment

        run_dir = capture_increment(args.home, port=args.port, full_history=args.full_history)
    else:
        run_dir = args.run_dir
    result = import_run(
        args.home,
        run_dir,
        batch_timeout_s=args.batch_timeout_s,
        stale_run_s=args.stale_run_s,
    )
    print(json.dumps(result, ensure_ascii=False, allow_nan=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
