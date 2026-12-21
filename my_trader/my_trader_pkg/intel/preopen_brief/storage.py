"""终稿原子发布与只读归档。"""

import json
from datetime import date
from pathlib import Path
from my_trader_pkg.common.atomic_io import atomic_write_json
from .contracts import Report


def day_dir(cfg, day: date) -> Path:
    return Path(cfg.report_dir) / "preopen_brief" / day.isoformat()


def read_json(path: Path, default=None):
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(
        path,
        json.loads(json.dumps(value, default=lambda v: v.isoformat(), allow_nan=False)),
        durable=True,
    )


def read_report(cfg, day: date) -> Report | None:
    raw = read_json(day_dir(cfg, day) / "report.json")
    if raw is None:
        return None
    report = Report.model_validate(raw)
    if report.trading_date != day:
        raise ValueError("归档日期不一致")
    return report


def read_failure_reason(cfg, day: date) -> str | None:
    value = read_json(day_dir(cfg, day) / "failure.json", {})
    if not isinstance(value, dict):
        raise ValueError("失败归档损坏")
    reason = value.get("reason_code")
    return reason if reason in {"deadline_missed", "sources_missing", "storage_error"} else None


def publish(cfg, day: date, report: dict):
    validated = Report.model_validate(report)
    write_json(day_dir(cfg, day) / "report.json", validated.model_dump(mode="json"))
