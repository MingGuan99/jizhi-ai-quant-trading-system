"""显式历史回补：用既有日线快照为历史业务日封存 backfill pack。

只封存独立回补包，不切换生产 switch、不推进日线水位、不伪装成当日导入。
每个 pack/收据带 ``historical_backfill=true`` 与 ``historical_available_at``。

用法::

    python -m my_trader_pkg.intel.market_data.historical_backfill \
        --state-root D:\\mynautilustrader-state --days 30 --end 20261113
    python -m my_trader_pkg.intel.market_data.historical_backfill \
        --state-root D:\\mynautilustrader-state --date 20261117

索引更新是**读改写合并**：保留既有业务日条目（含更早的 ``SEALED_BACKFILL``），
同日条目按本次结果幂等覆盖；源前置不满足时返回 2 且索引文件字节不变。
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import logging
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.market_data.universe_backfill import seal_universe_backfill
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger(__name__)


def _load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _reference(state_root: Path) -> dict[str, Any]:
    home = state_root / "data/lakehouse"
    watermark = _load_json(home / "stock-daily-watermark.json")
    if watermark.get("status") != "IMPORTED":
        raise ValueError("日线水位不是 IMPORTED，拒绝历史回补")
    run_id = watermark.get("run_id")
    if not isinstance(run_id, str) or not run_id or Path(run_id).name != run_id:
        raise ValueError("日线水位缺少合法 run_id")
    receipt_path = home / "daily-history-runs" / f"{run_id}.json"
    receipt = _load_json(receipt_path)
    for key in ("run_id", "status", "cutoff", "source_observed_at"):
        if receipt.get(key) != watermark.get(key):
            raise ValueError(f"日线水位与导入收据身份冲突: {key}")
    reference_path = receipt_path.with_name(f"{run_id}-reference.json")
    raw = reference_path.read_bytes()
    return {
        "home": home,
        "receipt": receipt,
        "reference_path": reference_path,
        "reference_sha256": hashlib.sha256(raw).hexdigest(),
    }


def _reference_entry(home: Path, reference_path: Path, sha256: str) -> dict[str, Any]:
    reference = _load_json(reference_path)
    return {
        "home": home,
        "receipt": _load_json(Path(reference["import_receipt"]["path"])),
        "reference_path": reference_path,
        "reference_sha256": sha256,
    }


def _target_day_reference(home: Path, day: dt.date) -> dict[str, Any] | None:
    """绑定目标业务日**自己的**官方快照；禁止拿更晚业务日快照顶替历史 PIT。

    水位快照（cutoff 晚于目标日）的官方元信息属于未来观测，用它补
    ``instrument_detail`` 会把未来名称/上市状态回填成历史事实。这里只在
    ``daily-history-runs`` 里找 cutoff == day 的既有导入收据；找不到就让
    seal 记录缺口，由消费端 ``UNIVERSE_BACKFILL_DETAIL_MISSING`` fail-closed。
    """
    runs = home / "daily-history-runs"
    if not runs.is_dir():
        return None
    candidates: list[tuple[dt.datetime, Path, str]] = []
    for reference_path in sorted(runs.glob("*-reference.json")):
        try:
            raw = reference_path.read_bytes()
            reference = json.loads(raw)
            receipt = _load_json(Path(reference["import_receipt"]["path"]))
            observed = dt.datetime.fromisoformat(str(receipt["source_observed_at"]))
        except (OSError, KeyError, TypeError, ValueError):
            logger.debug("跳过不可读的历史导入引用: %s", reference_path, exc_info=True)
            continue
        if (
            receipt.get("status") != "IMPORTED"
            or receipt.get("cutoff") != day.isoformat()
            or observed.tzinfo is None
        ):
            continue
        candidates.append((observed, reference_path, hashlib.sha256(raw).hexdigest()))
    if not candidates:
        return None
    observed, reference_path, sha256 = max(candidates)
    entry = _reference_entry(home, reference_path, sha256)
    entry["selection"] = {
        "source": "target_day_snapshot",
        "run_id": entry["receipt"].get("run_id"),
        "source_observed_at": entry["receipt"].get("source_observed_at"),
        "source_selected_at": observed.isoformat(),
    }
    return entry


def _calendar_days(reference_path: Path) -> list[dt.date]:
    """读取源快照官方日历（SH）的全部日期；``_trading_days`` 与前置校验共用。"""
    reference = _load_json(reference_path)
    calendar_path = Path(reference["official_calendar"]["path"])
    if not calendar_path.is_absolute():
        calendar_path = reference_path.parent / calendar_path
    calendar = _load_json(calendar_path)
    return sorted(dt.date.fromisoformat(stamp) for stamp in calendar["data"]["SH"]["dates"])


def _trading_days(reference_path: Path, end: dt.date, days: int) -> list[dt.date]:
    if days <= 0:
        raise ValueError("days 必须为正整数")
    eligible = [day for day in _calendar_days(reference_path) if day <= end]
    if len(eligible) < days:
        raise ValueError(f"官方日历不足 {days} 个交易日")
    return eligible[-days:]


def _select_days(
    reference_path: Path, end: dt.date, days: int, *, today: dt.date | None = None
) -> list[dt.date]:
    """只选已收盘的历史交易日；cutoff 当天不得回补。"""
    if days <= 0:
        raise ValueError("days 必须为正整数")
    cutoff = today or dt.datetime.now(CN_TZ).date()
    try:
        candidates = _trading_days(reference_path, end, days + 1)
    except ValueError:
        # 日历刚好只有 days 天时仍允许回补（下面再排除 cutoff 当天）。
        candidates = _trading_days(reference_path, end, days)
    selected = [day for day in candidates if day < cutoff][-days:]
    if len(selected) < days:
        raise ValueError(f"官方日历不足 {days} 个已收盘交易日")
    return selected


def _require_source_day(reference: Mapping[str, Any], reference_path: Path, day: dt.date) -> None:
    """封存前的源前置校验；任一不满足即 fail-closed，绝不先封后失败。"""
    cutoff = dt.date.fromisoformat(reference["receipt"]["cutoff"])
    if day > cutoff:
        raise ValueError(f"目标日 {day.isoformat()} 晚于日线 import cutoff {cutoff.isoformat()}")
    if day >= dt.datetime.now(CN_TZ).date():
        raise ValueError(f"目标日 {day.isoformat()} 不是已收盘的历史交易日")
    calendar = _calendar_days(reference_path)
    if day not in calendar:
        raise ValueError(f"官方日历不含目标日 {day.isoformat()}")
    previous = previous_trading_day(day)
    if previous not in calendar:
        raise ValueError(f"官方日历不含目标日前交易日 {previous.isoformat()}")


def _merge_index_entries(
    index: Path, summary: list[dict[str, Any]], receipt: Mapping[str, Any]
) -> dict[str, Any]:
    """读改写合并索引：保留既有业务日条目，同日按本次结果幂等覆盖。"""
    merged: dict[str, dict[str, Any]] = {}
    if index.is_file():
        try:
            document = json.loads(index.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"历史回补索引不可读，拒绝覆盖: {exc}") from exc
        if not isinstance(document, Mapping):
            raise ValueError("历史回补索引不是对象，拒绝覆盖")
        entries = document.get("days") or []
        if not isinstance(entries, list):
            raise ValueError("历史回补索引 days 不是数组，拒绝覆盖")
        for entry in entries:
            if not isinstance(entry, Mapping) or not isinstance(entry.get("business_day"), str):
                raise ValueError("历史回补索引条目缺少 business_day，拒绝覆盖")
            merged[entry["business_day"]] = dict(entry)
    for item in summary:
        merged[item["business_day"]] = item
    return {
        "generated_at": dt.datetime.now(CN_TZ).isoformat(),
        "reference_run_id": receipt["run_id"],
        "source_observed_at": receipt["source_observed_at"],
        "days": [merged[day] for day in sorted(merged)],
    }


#: 回补索引更新的跨进程锁文件后缀（锁粒度 = 该索引文件，残留无害）。
INDEX_LOCK_SUFFIX = ".lock"


def _write_merged_index(
    index: Path, summary: list[dict[str, Any]], receipt: Mapping[str, Any]
) -> dict[str, Any]:
    """读取、合并、原子替换在同一跨进程文件锁内完成（UP-V2-06）。

    两个回补写者各自读到旧索引、各自加入不同业务日时，若读在锁外，后替换者会吞掉
    先写的已封存业务日。取不到锁即抛 ``OSError``，调用方按既有口径拒绝，不写索引。
    """
    lock = index.with_name(index.name + INDEX_LOCK_SUFFIX)
    with exclusive_file_lock(lock):
        document = _merge_index_entries(index, summary, receipt)
        atomic_write_json(index, document)
    return document


def _blocked(message: str) -> int:
    print(
        json.dumps({"status": "BLOCKED", "error": message}, ensure_ascii=False, allow_nan=False),
        flush=True,
    )
    return 2


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="显式历史回补 backfill pack（不切换生产）")
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument("--date", default="", help="YYYYMMDD；单日模式，与 --days/--end 互斥")
    parser.add_argument("--days", type=int, default=None)
    parser.add_argument("--end", default="", help="YYYYMMDD；缺省取日线水位 cutoff")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.date and (args.days is not None or args.end):
        parser.error("--date 与 --days/--end 互斥")
    if args.days is None:
        args.days = 30
    if args.days <= 0:
        parser.error("--days 必须为正整数")

    state_root = args.state_root.resolve()
    try:
        reference = _reference(state_root)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return _blocked(f"历史回补源不可用: {exc}")
    if args.date:
        try:
            days = [dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()]
        except ValueError:
            parser.error("--date 必须为 YYYYMMDD")
    else:
        if args.end:
            try:
                end = dt.datetime.strptime(args.end, "%Y%m%d").replace(tzinfo=CN_TZ).date()
            except ValueError:
                parser.error("--end 必须为 YYYYMMDD")
        else:
            end = dt.date.fromisoformat(reference["receipt"]["cutoff"])
        try:
            days = _select_days(reference["reference_path"], end, args.days)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            return _blocked(f"历史回补日期选择失败: {exc}")

    summary: list[dict[str, Any]] = []
    if args.dry_run:
        summary = [{"business_day": day.isoformat(), "status": "DRY_RUN"} for day in days]
        print(
            json.dumps(
                {"dry_run": True, "count": len(summary), "days": summary},
                ensure_ascii=False,
                allow_nan=False,
                indent=2,
            ),
            flush=True,
        )
        return 0

    # 每个目标日优先绑自己的官方快照（instrument_detail 的 PIT 来源）；
    # 没有当日快照的日回落水位快照，seal 会把 instrument_detail 缺口写进包。
    day_references: dict[dt.date, dict[str, Any]] = {}
    for day in days:
        day_reference = _target_day_reference(reference["home"], day)
        if day_reference is None:
            day_reference = {
                **reference,
                "selection": {
                    "source": "watermark_fallback",
                    "run_id": reference["receipt"].get("run_id"),
                    "source_observed_at": reference["receipt"].get("source_observed_at"),
                },
            }
        day_references[day] = day_reference

    # 全部目标日先过源前置，再进入封存；前置失败时索引文件一个字节都不动。
    try:
        for day in days:
            day_reference = day_references[day]
            _require_source_day(day_reference, day_reference["reference_path"], day)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return _blocked(f"历史回补源前置校验失败: {exc}")

    try:
        for day in days:
            day_reference = day_references[day]
            result = seal_universe_backfill(
                str(day_reference["reference_path"]),
                day_reference["reference_sha256"],
                cutoff=day,
                home=reference["home"],
                source_selection=day_reference["selection"],
            )
            pack_path = Path(result["pack"]["path"])
            receipt_path = pack_path.parent / "receipt.json"
            receipt_sha256 = hashlib.sha256(receipt_path.read_bytes()).hexdigest()
            summary.append(
                {
                    "business_day": day.isoformat(),
                    "status": result.get("status"),
                    "pack_sha256": (result.get("pack") or {}).get("sha256"),
                    "pack_path": (result.get("pack") or {}).get("path"),
                    "receipt_path": str(receipt_path),
                    "receipt_sha256": receipt_sha256,
                    "historical_backfill": result.get("historical_backfill"),
                    "historical_available_at": result.get("historical_available_at"),
                    "instrument_detail_status": (result.get("instrument_detail") or {}).get(
                        "status"
                    ),
                    "source_run_id": day_reference["receipt"].get("run_id"),
                    "source_selection": day_reference["selection"],
                }
            )
            print(
                json.dumps(summary[-1], ensure_ascii=False, allow_nan=False),
                flush=True,
            )
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return _blocked(f"历史回补封存失败: {exc}")

    out = reference["home"] / "universe-backfill"
    out.mkdir(parents=True, exist_ok=True)
    index = out / "historical-backfill-index.json"
    try:
        document = _write_merged_index(index, summary, reference["receipt"])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return _blocked(f"历史回补索引合并失败: {exc}")
    print(
        json.dumps(
            {"index": str(index), "count": len(summary), "index_count": len(document["days"])},
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0 if all(item["status"] == "SEALED_BACKFILL" for item in summary) else 1


if __name__ == "__main__":
    sys.exit(main())
