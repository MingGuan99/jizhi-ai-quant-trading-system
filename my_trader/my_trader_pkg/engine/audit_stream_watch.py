"""R6-03：审计事件流分析器接线（把孤儿 ``AuditStreamAnalyzer`` 接进引擎运行时）。

背景（第六轮缺口复核 R6-03）
-------------------------------------------------
``audit/audit_stream_analyzer.py`` 的 ``AuditStreamAnalyzer`` 已实现报撤单频率
（``CancelRateRule`` 10s/60s/5min 三窗口）与下单频率 EWMA 突变
（``OrderFrequencyEwmaRule``）检测，但生产零调用——交易所标记的「频繁报撤/异常
下单节奏」在本地无自检告警、无证据留痕。adapter 层撤单硬限频是**预防**，本模块补
**检测 + 留痕 + 告警**这一层，二者互补。

本模块提供可测的接线编排（不改 ``AuditStreamAnalyzer`` 检测逻辑，仅复用其新增
``on_alert`` 回调）：

- :func:`resolve_dyn_audit_jsonl`：与 ``DynAuditEmitter`` 落盘同源解析事件流 JSONL 路径。
- :func:`start_audit_stream_analyzer`：引擎启动时拉起 daemon tail；env 门控
  ``MT_AUDIT_STREAM_ANALYZER_ENABLED``（默认开，检测层只读非侵入）；任何失败返回
  ``None``，**绝不阻断引擎启动**。

告警出口以 ``on_alert(alert_dict)`` 回调注入（解耦 ``alert_notifier``，便于测试）。
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.audit.audit_stream_analyzer import AuditStreamAnalyzer
from my_trader_pkg.env_utils import env_bool

logger = logging.getLogger("hx.audit_stream_watch")

#: dyn_audit 事件流文件名（与 ``DynAuditEmitter._writer`` 落盘名同源）。
_DYN_AUDIT_JSONL_NAME = "dyn_audit_events.jsonl"


def analyzer_enabled() -> bool:
    """检测层默认开（只读 tail、非侵入）；仅显式 0/false/no/off 才关。"""
    return env_bool("MT_AUDIT_STREAM_ANALYZER_ENABLED", True)


def resolve_dyn_audit_jsonl(emitter: Any | None = None) -> Path:
    """解析 dyn_audit 事件流 JSONL 路径（与 ``DynAuditEmitter`` 落盘同源）。

    优先取传入/单例 emitter 的公共 ``log_dir``；拿不到时退回 ``logs/``（与
    ``DynAuditEmitter`` 默认 ``log_dir="logs"`` + 引擎 cwd=my_trader 一致）。
    """
    if emitter is None:
        try:
            from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter

            emitter = get_dyn_audit_emitter()
        except Exception:  # 拿不到 emitter 不该阻断解析（BLE001 已在 ruff ignore 列表）
            emitter = None
    log_dir = getattr(emitter, "log_dir", None) if emitter is not None else None
    if log_dir is None:
        log_dir = Path("logs")
    return Path(log_dir) / _DYN_AUDIT_JSONL_NAME


def start_audit_stream_analyzer(
    *,
    jsonl_path: str | Path | None = None,
    anomaly_log_dir: str | Path | None = None,
    on_alert: Callable[[dict], None] | None = None,
    config: dict | None = None,
    emitter: Any | None = None,
) -> AuditStreamAnalyzer | None:
    """引擎启动时拉起 ``AuditStreamAnalyzer`` tail dyn_audit 事件流。

    Returns
    -------
    AuditStreamAnalyzer | None
        成功返回已 ``start()`` 的分析器（引擎停机时调 ``.stop()``）；被 env 关闭或
        启动异常返回 ``None``（fail-safe，不阻断引擎）。
    """
    if not analyzer_enabled():
        logger.info("audit_stream_analyzer 已禁用 (MT_AUDIT_STREAM_ANALYZER_ENABLED=0)")
        return None
    path = Path(jsonl_path) if jsonl_path is not None else resolve_dyn_audit_jsonl(emitter)
    a_dir = Path(anomaly_log_dir) if anomaly_log_dir is not None else path.parent
    analyzer: AuditStreamAnalyzer | None = None
    try:
        analyzer = AuditStreamAnalyzer(
            jsonl_path=path,
            config=config,
            anomaly_log_dir=a_dir,
            on_alert=on_alert,
        )
        analyzer.start()
    except Exception:  # 检测层启动失败不得掀翻引擎（BLE001 已在 ruff ignore 列表）
        analyzer = None
        logger.warning("audit_stream_analyzer 启动失败（非致命）", exc_info=True)
    if analyzer is not None:
        logger.info("audit_stream_analyzer 已启动: tail=%s anomaly_dir=%s", path, a_dir)
    return analyzer


__all__ = [
    "analyzer_enabled",
    "resolve_dyn_audit_jsonl",
    "start_audit_stream_analyzer",
]
