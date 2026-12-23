"""intel 看门狗告警辅助：出站（聚合/限量/退避/去重/状态）与告警证据摘要.

自 ``intel_batch_watchdog.py`` 拆出（冰川池审计 E-02/E-04/E-05/E-12，2026-12-03），
不是计划任务入口，只被看门狗导入。

出站（``notify_alerts``）：
1. 同泳道聚合成一条摘要，每轮出站不超过 ``MAX_OUTBOUND_PER_ROUND`` 次；
   被折叠的告警逐条列在摘要里，完整原文仍逐条写在 intel_watchdog.log；
2. 每次出站读 ``l3_alert.last_delivery_ok()``：未送达不写去重态，下一轮重试；
   限频（飞书 11232 / HTTP 429）立即停止本轮并按指数退避；
3. 持续型告警（当日未运行、批次降级等）按「批 + 类别 + 业务日」去重，文案变化
   不再绕过去重；同日最多推 ``PERSISTENT_DAILY_CAP`` 次，重推带持续时长。

去重态文件保持旧平铺格式（告警文本 → ISO 时刻）可读，新增 ``__persistent__`` /
``__backoff__`` 两个保留键。
"""

from __future__ import annotations

import fnmatch
import json
import logging
import re
import sys
import tomllib
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

_APP_ROOT = Path(__file__).resolve().parents[1]
if str(_APP_ROOT) not in sys.path:
    sys.path.insert(0, str(_APP_ROOT))
from my_trader_pkg.common.tz_utils import as_cn
from my_trader_pkg.intel.heartbeat import degrade_reason_summary

# 与看门狗同名 logger：main() 挂的 FileHandler 同样落 intel_watchdog.log。
logger = logging.getLogger("intel.watchdog")

DEDUP_WINDOW_S = 7200  # 同一告警（或同一持续型键）2 小时内只推一次
PERSISTENT_KINDS = (
    "当日未运行",
    "当日未真实运行",
    "批次降级",
    "批次失败",
    "心跳缺失",
    "心跳停滞",
    "上游业务日不匹配",
)
PERSISTENT_DAILY_CAP = 3
LANE_PREFIXES = ("bc", "st", "ms", "lt", "mt")
MAX_OUTBOUND_PER_ROUND = 3
SUMMARY_ITEM_CHARS = 400
# 限频退避：首次 20 分钟 ⇒ 下一轮（30 分钟节拍）即可重试；连续限频翻倍，封顶 4 小时。
RATE_LIMIT_MARKERS = ("11232", "HTTP 429", "frequency limit", "too many requests")
BACKOFF_BASE_S = 1200
BACKOFF_MAX_S = 4 * 3600
# 登记 glob 里的日期占位：宽通配 `*` 或八位数字字符类（D-07 收窄写法）。
_DAY_PLACEHOLDER = re.compile(r"\*|(?:\[0-9\]){8}")
STATE_PERSISTENT = "__persistent__"
STATE_BACKOFF = "__backoff__"


# ---------------------------------------------------------------- 告警证据摘要


def batch_key_day(data: dict) -> date | None:
    """心跳 ``batch_key``（``YYYYMMDD:slot:batch``）的业务日段；缺失/非法返回 None.

    解析复用 ``source_registry.parse_batch_key`` 单源，不另写键格式。
    """
    raw = data.get("batch_key")
    if not isinstance(raw, str):
        return None
    try:
        from my_trader_pkg.intel.source_registry import parse_batch_key
    except ImportError:
        logger.warning("batch_key 解析器不可用, 本批按旧口径判定", exc_info=True)
        return None
    key = parse_batch_key(raw)
    return key.biz_date if key is not None else None


def bc_research_failure_reason(data_dir: Path, day: date) -> str:
    """同业务日研究批失败收据的 ``reason``（路径复用 research_report.failure_path）。"""
    try:
        from my_trader_pkg.intel.bc.research_report import failure_path
        from my_trader_pkg.intel.config import IntelConfig

        path = failure_path(IntelConfig(data_dir=data_dir), day)
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
    except FileNotFoundError:
        return ""
    except (ImportError, OSError, ValueError, TypeError) as exc:
        logger.warning("bc_research 失败收据读取失败 (%s: %s)", type(exc).__name__, exc)
        return ""
    return degrade_reason_summary(payload.get("reason")) if isinstance(payload, dict) else ""


def terminal_detail(batch: str, data: dict, data_dir: Path) -> str:
    """E-04：终态告警的原因摘要 —— 业务日 + 心跳 message（约 160 字）+ 研究批失败收据原因."""
    day = batch_key_day(data)
    parts: list[str] = []
    if day is not None:
        parts.append(f"业务日 {day.isoformat()}")
    message = degrade_reason_summary(data.get("message"))
    if message:
        parts.append(message)
    if batch == "bc_research" and day is not None:
        reason = bc_research_failure_reason(data_dir, day)
        if reason:
            parts.append(f"失败收据: {reason}")
    return (" — " + "；".join(parts)) if parts else ""


def upstream_day_mismatch(data: dict) -> str:
    """E-12：期望同业务日（expected_day=same）却记录为他日（other_day）的上游清单."""
    upstreams = data.get("upstreams")
    if not isinstance(upstreams, list):
        return ""
    lagging = [
        f"{item.get('batch')} 记录日 {item.get('date') or '?'}"
        for item in upstreams
        if isinstance(item, dict)
        and item.get("expected_day") == "same"
        and item.get("relation") == "other_day"
    ]
    return ", ".join(lagging)


def today_output_evidence(batch: str, day: date, data_dir: Path, app_root: Path) -> str:
    """E-05：当日产物是否已存在；命中返回文件名，否则空串.

    产物落点只认 ``configs/batch_outputs.toml`` 的登记 glob（产出哨兵同一份登记），
    把其中唯一的日期占位换成业务日 ``YYYYMMDD``，``data/intel/`` 前缀换成本机 intel
    数据目录。日期占位两种写法都认：宽通配 ``*``，以及收窄后的八位数字字符类
    ``[0-9]`` ×8（D-07 收窄登记后若只认 ``*``，就再也找不到当日产物，补跑场景会
    误报「当日未运行」）。代入后的文件名仍须满足原 glob，才算当日产物。
    未登记、glob 形态不符或读不到登记时返回空串（按「无当日证据」处理）。
    """
    try:
        registry = tomllib.loads(
            (app_root / "configs" / "batch_outputs.toml").read_text(encoding="utf-8")
        )
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as exc:
        logger.warning("产物登记读取失败, 当日证据按缺失处理 (%s: %s)", type(exc).__name__, exc)
        return ""
    tasks = registry.get("tasks")
    spec = tasks.get(f"mynautilustrader_intel_{batch}") if isinstance(tasks, dict) else None
    outputs = spec.get("outputs") if isinstance(spec, dict) else None
    prefix = "data/intel/"
    for pattern in outputs if isinstance(outputs, list) else ():
        rel = str(pattern)
        if not rel.startswith(prefix):
            continue
        dated, n = _DAY_PLACEHOLDER.subn(f"{day:%Y%m%d}", rel)
        if n != 1 or not fnmatch.fnmatchcase(dated, rel):
            continue
        path = data_dir / dated[len(prefix) :]
        if path.is_file():
            return path.name
    return ""


# ---------------------------------------------------------------- 出站


def persistent_key(alert: str, day: date) -> str | None:
    head, _, rest = alert.partition(" ")
    for kind in PERSISTENT_KINDS:
        if rest.startswith(kind):
            return f"{head}|{kind}|{day.isoformat()}"
    return None


def alert_lane(alert: str) -> str:
    head = alert.split(" ", 1)[0]
    prefix, sep, _ = head.partition("_")
    return prefix if sep and prefix in LANE_PREFIXES else "其他"


def parse_ts(raw: object) -> datetime | None:
    try:
        return as_cn(datetime.fromisoformat(str(raw)))
    except (TypeError, ValueError):
        return None


def load_alert_state(state_file: Path, now: datetime) -> dict:
    """读去重态；旧平铺格式/损坏/非对象一律可读不抛，并裁掉过期条目。"""
    try:
        state = json.loads(state_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    if not isinstance(state, dict):
        logger.warning("告警去重态不是对象, 按空状态重建: %s", state_file)
        state = {}
    today = now.date().isoformat()
    persistent = state.get(STATE_PERSISTENT)
    state[STATE_PERSISTENT] = {
        key: rec
        for key, rec in (persistent.items() if isinstance(persistent, dict) else ())
        if isinstance(rec, dict) and key.endswith(today)
    }
    for key in [k for k in state if not k.startswith("__")]:
        ts = parse_ts(state[key])
        if ts is not None and (now - ts).total_seconds() > 86400:
            del state[key]  # 文本去重窗口只有 2h，隔日条目无读者
    return state


def due_alerts(alerts: list[str], state: dict, now: datetime) -> list[tuple[str, str | None, str]]:
    """按去重态挑出本轮应推的 ``(告警, 持续型键, 展示文本)``；顺带登记持续型首见时刻."""
    persistent = state[STATE_PERSISTENT]
    due: list[tuple[str, str | None, str]] = []
    for alert in dict.fromkeys(alerts):
        key = persistent_key(alert, now.date())
        if key is None:
            last = parse_ts(state.get(alert))
            if last is None or (now - last).total_seconds() >= DEDUP_WINDOW_S:
                due.append((alert, None, alert))
            continue
        rec = persistent.setdefault(key, {"first": now.isoformat(), "count": 0})
        count = int(rec.get("count") or 0)
        last = parse_ts(rec.get("last"))
        if count >= PERSISTENT_DAILY_CAP or (
            last is not None and (now - last).total_seconds() < DEDUP_WINDOW_S
        ):
            continue
        first = parse_ts(rec.get("first")) or now
        hours = (now - first).total_seconds() / 3600.0
        shown = (
            alert
            if count == 0 and hours < 0.5
            else (f"{alert}（持续 {hours:.1f}h，今日第 {count + 1} 次）")
        )
        due.append((alert, key, shown))
    return due


def lane_messages(due: list[tuple[str, str | None, str]]) -> list[tuple[str, list]]:
    """同泳道聚合；泳道数超出出站上限时，余下泳道并入最后一条（逐条列出，不丢信息）."""
    lanes: dict[str, list] = {}
    for item in due:
        lanes.setdefault(alert_lane(item[0]), []).append(item)
    groups = list(lanes.items())
    if len(groups) > MAX_OUTBOUND_PER_ROUND:
        head = groups[: MAX_OUTBOUND_PER_ROUND - 1]
        rest = groups[MAX_OUTBOUND_PER_ROUND - 1 :]
        names = "/".join(name for name, _ in rest)
        groups = head + [(f"其余泳道({names})", [i for _, items in rest for i in items])]
    messages: list[tuple[str, list]] = []
    for lane, items in groups:
        if len(items) == 1:
            messages.append((f"[intel-watchdog] {items[0][2]}", items))
            continue
        body = " | ".join(
            f"{n}) {degrade_reason_summary(shown, SUMMARY_ITEM_CHARS)}"
            for n, (_, _, shown) in enumerate(items, 1)
        )
        messages.append((f"[intel-watchdog] {lane} 泳道 {len(items)} 条告警: {body}", items))
    return messages


def send_one(l3_alert: Any, text: str) -> tuple[bool, str | None]:
    """发一条并读回送达判定（与 task_health_sentinel._notify 同口径）."""
    reset = getattr(l3_alert, "reset_delivery_verdict", None)
    if callable(reset):
        reset()
    local_ok = bool(l3_alert.notify(text))
    verdict_fn = getattr(l3_alert, "last_delivery_ok", None)
    verdict = verdict_fn() if callable(verdict_fn) else None
    error_fn = getattr(l3_alert, "last_delivery_error", None)
    error = error_fn() if callable(error_fn) else None
    return (local_ok if verdict is None else bool(verdict)), error


def notify_alerts(alerts: list[str], now: datetime, state_file: Path) -> None:
    """按去重态出站并回写状态（见模块说明）；异常向上抛，由调用方兜底不中断看门狗。"""
    state = load_alert_state(state_file, now)
    due = due_alerts(alerts, state, now)
    raw_backoff = state.get(STATE_BACKOFF)
    backoff: dict = raw_backoff if isinstance(raw_backoff, dict) else {}
    until = parse_ts(backoff.get("until"))
    if due and until is not None and now < until:
        logger.warning("告警出口限频退避至 %s, 本轮 %d 条待下轮重试", until.isoformat(), len(due))
        due = []
    if due:
        # 顺序纪律: 先推后写 state —— 只有确认送达的条目才写去重态
        import l3_alert

        for text, items in lane_messages(due):
            delivered, error = send_one(l3_alert, text)
            if delivered:
                state.pop(STATE_BACKOFF, None)
                for alert, key, _ in items:
                    if key is None:
                        state[alert] = now.isoformat()
                    else:
                        rec = state[STATE_PERSISTENT][key]
                        rec["last"] = now.isoformat()
                        rec["count"] = int(rec.get("count") or 0) + 1
                continue
            if any(m.lower() in str(error or "").lower() for m in RATE_LIMIT_MARKERS):
                strikes = int(backoff.get("strikes") or 0) + 1
                wait_s = min(BACKOFF_BASE_S * 2 ** (strikes - 1), BACKOFF_MAX_S)
                until = now + timedelta(seconds=wait_s)
                state[STATE_BACKOFF] = {"until": until.isoformat(), "strikes": strikes}
                logger.warning("告警出口被限频 (%s), 退避 %ds, 本轮停止出站", error, wait_s)
                break
            logger.warning("告警未送达 (%s), 不记去重态, 下轮重试: %s", error, text[:200])
    state_file.parent.mkdir(parents=True, exist_ok=True)
    state_file.write_text(json.dumps(state, ensure_ascii=False, allow_nan=False), encoding="utf-8")
