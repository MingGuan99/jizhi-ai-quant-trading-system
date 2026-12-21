"""EOD 漂移状态文件 + 次日实盘启动闸（DQ-XTC-039 裁决实施，2026-08-19）。

链路：``tools/eod_reconcile.py`` 每次运行后写 ``eod_drift_status.json``；
``run_hft_engine`` 以实盘模式启动时评估闸门 —— 「最近一个已完成交易日的
对账为 critical 且无人工 ACK」→ fail-closed 拒绝实盘启动（exit 2）。

- 状态文件：默认 ``<eod.report_dir>/eod_drift_status.json``，
  env ``MT_EOD_DRIFT_STATUS_FILE`` 覆盖（读写两侧同源）；
- ACK：同目录 ``eod_drift_ack_<YYYYMMDD>.json``（人工复盘后落盘），
  或 ``python my_trader_pkg/tools/eod_reconcile.py --ack <YYYYMMDD> --by <name>``；
- 不阻断：状态缺失/过期（EOD 未跑只告警不拦）、非 critical、已 ACK、
  ``MT_EOD_DRIFT_GATE`` ∈ {0/off/false/no} 显式关闭、交易日历持续不可判定；
- 阻断：最新已完成交易日 critical 未 ACK、状态文件损坏/结构非法
  （写侧原子写 tmp+replace，正常不会出现半写）。

权威方向原则（DQ-XTC-032 追认）：柜台=真值，本地永不自动改写 —— 本闸
只做「阻断 + 人工复盘后 ACK」，不做任何自动纠正。
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path

from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger("hx.eod.drift_gate")

_STATUS_FILENAME = "eod_drift_status.json"
_GATE_DISABLE_VALUES = frozenset({"0", "off", "false", "no"})
_MAX_LOOKBACK_DAYS = 15


def _norm_trade_date(trade_date: str) -> str:
    """闸比较 / ACK 文件名只认数字日：``2026-08-18`` 与 ``20260818`` 同日。"""
    return "".join(ch for ch in str(trade_date) if ch.isdigit())


def default_status_path() -> Path:
    """状态文件路径：env 覆盖 > eod.report_dir（与报告目录同源）> logs/。"""
    # R8 P3 收敛: 显式路径覆盖语义 → env_str_raw 直读白名单
    override = env_str_raw("MT_EOD_DRIFT_STATUS_FILE")
    if override:
        return Path(override)
    try:
        from .eod_reconciliation import _get_report_dir

        return Path(_get_report_dir()) / _STATUS_FILENAME
    except Exception:
        return Path("logs") / _STATUS_FILENAME


def gate_disabled() -> bool:
    # R8 P3 收敛: 禁用闸 token 集合判定 → env_str_raw 直读白名单 (内部已 strip)
    return env_str_raw("MT_EOD_DRIFT_GATE").lower() in _GATE_DISABLE_VALUES


def passage_log_level(reason: str) -> int:
    """放行原因 → 引擎侧日志级别。

    missing/stale 语义为「EOD 未跑, 仅告警不拦」（docstring 承诺）—— 对齐
    WARNING 级：EOD runner 未部署的机器上闸会持续 missing 放行, 若只有
    INFO 日志则防线静默失效无人感知; 其余放行原因（clean/acked/disabled/
    calendar-unavailable）INFO 即可。
    """
    return logging.WARNING if reason.startswith(("missing", "stale")) else logging.INFO


def write_drift_status(
    *,
    trade_date: str,
    has_critical_drift: bool,
    critical_count: int = 0,
    report_path: str = "",
    status_path: Path | None = None,
) -> Path:
    """EOD 工具运行后落状态（原子写：tmp + replace，防半写被闸误读）。"""
    path = status_path if status_path is not None else default_status_path()
    payload = {
        "schema": 1,
        "trade_date": trade_date,
        "has_critical_drift": bool(has_critical_drift),
        "critical_count": int(critical_count),
        "report_path": str(report_path),
        "generated_at": now_cn().isoformat(timespec="seconds"),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    tmp.replace(path)
    return path


def ack_path_for(trade_date: str, status_path: Path | None = None) -> Path:
    base = status_path if status_path is not None else default_status_path()
    return base.parent / f"eod_drift_ack_{_norm_trade_date(trade_date)}.json"


def acknowledge_drift(
    trade_date: str,
    *,
    acked_by: str = "manual",
    status_path: Path | None = None,
) -> Path:
    """人工 ACK 落盘：复盘确认漂移原因并处置后，解除该交易日的启动阻断。"""
    path = ack_path_for(trade_date, status_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "trade_date": trade_date,
        "acked_by": acked_by,
        "acked_at": now_cn().isoformat(timespec="seconds"),
    }
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    return path


def latest_completed_trading_day(now: datetime | None = None) -> str | None:
    """最近一个已完成交易日（YYYYMMDD，不含今天）。

    日历持续不可判定（strict 降级 fail-closed 全 False）时返回 None ——
    闸侧对该情形不阻断（阻断会因日历故障永久 brick 实盘；下单时刻的
    严格日历闸由 trading_session 自身承担）。
    """
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    cur = now or now_cn()
    for _ in range(_MAX_LOOKBACK_DAYS):
        cur = cur - timedelta(days=1)
        if is_trading_day_strict(cur):
            return cur.strftime("%Y%m%d")
    return None


def evaluate_startup_gate(
    *,
    now: datetime | None = None,
    status_path: Path | None = None,
) -> tuple[bool, str]:
    """实盘启动闸评估：返回 (是否阻断, 原因)。

    只在「状态文件的 trade_date 不低于最近一个已完成交易日 且 critical 且
    未 ACK」时阻断。stale 仅表示状态比预期旧（EOD 未跑，只告警不拦）；
    当日收盘后写出的 critical（trade_date > expected）仍须按未 ACK 阻断，
    避免当晚重启绕过闸。
    """
    if gate_disabled():
        return (False, "disabled(MT_EOD_DRIFT_GATE)")
    path = status_path if status_path is not None else default_status_path()
    if not path.is_file():
        return (False, "missing(EOD 状态缺失, 仅告警)")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return (True, f"corrupt(状态文件损坏 {path}: {exc})")
    if not isinstance(payload, dict) or not str(payload.get("trade_date", "")):
        return (True, f"corrupt(状态文件结构非法 {path})")
    trade_date = _norm_trade_date(payload["trade_date"])
    if not trade_date:
        return (True, f"corrupt(状态文件结构非法 {path})")
    expected = latest_completed_trading_day(now)
    if expected is None:
        return (False, "calendar-unavailable(交易日历不可判定, 不阻断)")
    if trade_date < expected:
        return (False, f"stale(status={trade_date}, expected={expected})")
    if not payload.get("has_critical_drift"):
        return (False, f"clean({trade_date})")
    if ack_path_for(trade_date, path).is_file():
        return (False, f"acked({trade_date})")
    return (
        True,
        f"上一交易日({trade_date}) EOD 对账 critical 漂移未 ACK（报告: "
        f"{payload.get('report_path') or '(未知)'}；复盘后 "
        f"python my_trader_pkg/tools/eod_reconcile.py --ack {trade_date}）",
    )


__all__ = [
    "ack_path_for",
    "acknowledge_drift",
    "default_status_path",
    "evaluate_startup_gate",
    "gate_disabled",
    "latest_completed_trading_day",
    "passage_log_level",
    "write_drift_status",
]
