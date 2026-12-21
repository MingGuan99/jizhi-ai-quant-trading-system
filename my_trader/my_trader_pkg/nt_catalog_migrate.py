"""N-11 存量 hive parquet → NT ``ParquetDataCatalog`` 转换与对账.

双读期结束后：catalog 目录只走官方 API；hive / 单文件 wire 仍走
``parquet_to_*``。本模块把存量 hive 转成 catalog，并对 bid/ask/size/ts 抽样对账。

字段纪律与录制端一致（``scripts/market_recorder.py``）：
last / turnover / 十档 JSON **不**写入 QuoteTick。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class HiveConvertReport:
    files_read: int
    rows_seen: int
    ticks_written: int
    skipped_invalid: int
    # 2026-08-23 24h 审计追修: 读取失败文件数 (此前只 warning 不计数,
    # 全部读失败时 CLI 退出码 0 = 伪成功, 调度会静默漏转整批数据).
    # ``files_read`` 保持「尝试的文件数」语义 (含失败), 成功数 = files_read - files_failed.
    files_failed: int = 0


@dataclass(frozen=True)
class TickReconcileReport:
    compared: int
    mismatched: int
    only_legacy: int
    only_catalog: int

    @property
    def ok(self) -> bool:
        return self.mismatched == 0 and self.only_legacy == 0 and self.only_catalog == 0


def list_hive_parquet_files(hive_root: Path) -> list[Path]:
    """列出 ``symbol=*/date=*/*.parquet``（与 ``Level2Recorder`` / ``historical.py`` 对齐）。"""
    root = Path(hive_root)
    if not root.is_dir():
        return []
    return sorted(root.glob("symbol=*/date=*/*.parquet"))


def quote_ticks_from_wire_rows(rows: list[dict[str, Any]]) -> list[Any]:
    """wire 行 → QuoteTick。非法价/编号跳过；价格字符串固定两位小数（与录制端一致）。"""
    if not rows:
        return []
    try:
        from nautilus_trader.model import QuoteTick
        from nautilus_trader.model import InstrumentId
        from nautilus_trader.model import Price, Quantity
    except ImportError:
        _logger.warning("nautilus_trader 不可用，无法构造 QuoteTick")
        return []

    ticks: list[Any] = []
    for r in rows:
        bid = float(r.get("bid_price") or 0.0)
        ask = float(r.get("ask_price") or 0.0)
        if bid <= 0.0 or ask <= 0.0:
            continue
        try:
            iid = InstrumentId.from_str(str(r.get("instrument_id") or ""))
            ts = int(r.get("timestamp_ns") or r.get("ts_event") or 0)
            ticks.append(
                QuoteTick(
                    instrument_id=iid,
                    bid_price=Price.from_str(f"{bid:.2f}"),
                    ask_price=Price.from_str(f"{ask:.2f}"),
                    bid_size=Quantity.from_str(f"{max(float(r.get('bid_size') or 0.0), 0.0):.0f}"),
                    ask_size=Quantity.from_str(f"{max(float(r.get('ask_size') or 0.0), 0.0):.0f}"),
                    ts_event=ts,
                    ts_init=ts,
                )
            )
        except Exception as e:
            _logger.debug("hive→QuoteTick 跳过非法行: %s", e)
    return ticks


def write_quote_ticks_to_catalog(catalog_root: Path, ticks: list[Any]) -> int:
    """写入 NT catalog。空列表零行为。"""
    if not ticks:
        return 0
    from nautilus_trader.persistence import ParquetDataCatalog

    dest = Path(catalog_root)
    dest.mkdir(parents=True, exist_ok=True)
    # rc7 已删除泛化 write_data，按数据类型显式走 write_quote_ticks
    ParquetDataCatalog(str(dest)).write_quote_ticks(ticks)
    return len(ticks)


def convert_hive_to_catalog(hive_root: Path, catalog_root: Path) -> HiveConvertReport:
    """读存量 hive，写入 catalog。不原地改写 hive。"""
    files = list_hive_parquet_files(hive_root)
    rows_seen = 0
    files_failed = 0
    ticks: list[Any] = []
    for f in files:
        try:
            import pyarrow.parquet as pq

            rows = pq.read_table(f).to_pylist()
        except Exception as e:
            files_failed += 1
            _logger.warning("读取 hive parquet 失败 path=%s: %s", f, e)
            continue
        rows_seen += len(rows)
        ticks.extend(quote_ticks_from_wire_rows(rows))
    written = write_quote_ticks_to_catalog(catalog_root, ticks)
    return HiveConvertReport(
        files_read=len(files),
        rows_seen=rows_seen,
        ticks_written=written,
        skipped_invalid=max(rows_seen - written, 0),
        files_failed=files_failed,
    )


def _tick_key(tick: Any) -> tuple[int, str, str, str, str]:
    return (
        int(tick.ts_event),
        f"{float(tick.bid_price):.4f}",
        f"{float(tick.ask_price):.4f}",
        f"{float(tick.bid_size):.0f}",
        f"{float(tick.ask_size):.0f}",
    )


def reconcile_quote_ticks(legacy: list[Any], catalog: list[Any]) -> TickReconcileReport:
    """对账 bid/ask/size/ts。last/turnover 不在 QuoteTick，不比。"""
    legacy_keys = [_tick_key(t) for t in legacy]
    catalog_keys = [_tick_key(t) for t in catalog]
    legacy_bag: dict[tuple[int, str, str, str, str], int] = {}
    catalog_bag: dict[tuple[int, str, str, str, str], int] = {}
    for k in legacy_keys:
        legacy_bag[k] = legacy_bag.get(k, 0) + 1
    for k in catalog_keys:
        catalog_bag[k] = catalog_bag.get(k, 0) + 1
    only_legacy = 0
    only_catalog = 0
    mismatched = 0
    compared = 0
    all_keys = set(legacy_bag) | set(catalog_bag)
    for k in all_keys:
        a = legacy_bag.get(k, 0)
        b = catalog_bag.get(k, 0)
        shared = min(a, b)
        compared += shared
        if a > b:
            only_legacy += a - b
        elif b > a:
            only_catalog += b - a
        if a != b:
            mismatched += abs(a - b)
    return TickReconcileReport(
        compared=compared,
        mismatched=mismatched,
        only_legacy=only_legacy,
        only_catalog=only_catalog,
    )
