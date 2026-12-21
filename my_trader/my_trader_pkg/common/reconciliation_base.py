"""对账基础模块 — 公共工具函数 (R-29 收敛 2026-05-10).

提供：
  - ``ReconThreshold``      — 对账阈值配置 dataclass
  - ``save_json_report()``   — 统一 JSON 报告持久化
  - ``format_md_table()``    — 统一 Markdown 表格生成
  - ``load_json_report()``   — JSON 报告加载

原 ``BaseReconciler`` 仅有一个子类 ``SignalReconciler``，
且子类未使用其方法（check_threshold / save 均自行内联实现），
已收敛为独立类。阈值配置直接通过 ``ReconThreshold`` 传递。
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown

logger = logging.getLogger(__name__)


@dataclass
class ReconThreshold:
    """对账阈值配置."""

    consistency_min_pct: float = 90.0
    position_tolerance: int = 0
    notional_tolerance: float = 1.0
    alert_enabled: bool = True
    signal_match_window_ns: int = 5_000_000_000
    signal_latency_alert_ns: int = 5_000_000_000
    quantity_delta_alert: float = 0.0
    quantity_delta_alert_ratio: float = 0.0


DEFAULT_THRESHOLD = ReconThreshold()


def save_json_report(
    report_dict: dict[str, Any],
    report_dir: str | Path,
    filename: str,
) -> str:
    """保存对账报告为 JSON 文件."""
    dir_path = Path(report_dir)
    dir_path.mkdir(parents=True, exist_ok=True)
    file_path = dir_path / filename
    file_path.write_text(
        json.dumps(report_dict, ensure_ascii=False, indent=2, default=str, allow_nan=False),
        encoding="utf-8",
    )
    logger.info("对账报告已保存: %s", file_path)
    return str(file_path)


def format_md_table(headers: list[str], rows: list[list[str]]) -> str:
    """生成 Markdown 表格字符串."""
    if not headers:
        return ""
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join("---" for _ in headers) + " |",
    ]
    for row in rows:
        lines.append("| " + " | ".join(str(c) for c in row) + " |")
    return "\n".join(lines)


def load_json_report(path: Path) -> dict[str, Any] | None | Unknown:
    """加载 JSON 对账报告；文件缺失 → ``None``（确定无报告）; 读失败/损坏 → ``Unknown``.

    exec-20260926 三态收敛：``path.exists()`` 前置守承载「确定缺失」，except 是纯
    「读值未知」。调用方须对 ``Unknown`` 显式分派，禁止当成「无报告」静默继续。
    """
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as e:
        logger.warning("对账报告加载失败 (读值未知) %s: %s", path, e)
        return Unknown("reconciliation report unreadable")


__all__ = [
    "DEFAULT_THRESHOLD",
    "ReconThreshold",
    "format_md_table",
    "load_json_report",
    "save_json_report",
]
